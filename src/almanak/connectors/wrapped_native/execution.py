"""Execution adapter for direct native <-> canonical wrapped-native wrap and unwrap actions."""

from eth_abi import encode

from almanak.chains import evm_network
from almanak.connectors.gas_lifecycle import GasLifecycle, KindCounts
from almanak.connectors.wrapped_native.models import (
    Operation,
    Snapshot,
    UnwrapIntent,
    UnwrapOperation,
    WrapIntent,
    WrapOperation,
)
from almanak.connectors.wrapped_native.pins import pinned_identity, verify_wrapped_native
from almanak.connectors.wrapped_native.state import Outcome
from almanak.gateway.accounts import ContractCall
from almanak.gateway.ethereum import DataError
from almanak.gateway.evm_fees import charged_fees
from almanak.gateway.production_config import execution_gas
from almanak.gateway.wrap_evidence import wrap_flows
from almanak.models import AssetAmount, Block

# Standard WETH9 / canonical wrapped-native selectors:
# keccak("deposit()")[:4] and keccak("withdraw(uint256)")[:4].
DEPOSIT_SELECTOR = "0xd0e30db0"
WITHDRAW_SELECTOR = "0x2e1a7d4d"


def pinned(block: Block) -> dict:
    return {"blockHash": block.hash, "requireCanonical": True}


def snapshot(backend, name: str, block: Block, reference=None) -> Snapshot:
    """Read native balance, wrapped ERC-20 balance and verified contract identity at `block`."""
    target = backend.config.target(name)
    reader = backend.reader
    fund = target.fund
    chain_id = fund.chain.chain_id
    contract = verify_wrapped_native(reader, chain_id, block)
    native = int(reader._rpc("eth_getBalance", [fund.address, pinned(block)]), 16)
    (wrapped,) = reader.call(
        target.wrapped_asset.reference,
        "balanceOf(address)",
        block,
        inputs=("address",),
        args=(fund.address,),
    )
    return Snapshot(
        target=target,
        block=block,
        native_balance=AssetAmount(asset=target.native_asset, amount=native),
        wrapped_balance=AssetAmount(asset=target.wrapped_asset, amount=wrapped),
        contract=contract,
        payer=fund,
    )


def plan_operation(config, state, intent, before: Snapshot) -> Operation:
    """Turn a WrapIntent or UnwrapIntent into its single transaction operation."""
    target = intent.target
    if isinstance(intent, WrapIntent):
        return WrapOperation(
            account=target.account,
            allocation=target.allocation,
            target=target,
            amount=intent.amount,
        )
    if isinstance(intent, UnwrapIntent):
        return UnwrapOperation(
            account=target.account,
            allocation=target.allocation,
            target=target,
            amount=intent.amount,
        )
    raise ValueError("unsupported wrapped-native intent")


def plan_call(config, operation: Operation) -> ContractCall:
    """Encode `deposit()` (payable, 0 approvals) or `withdraw(uint256)` (value=0, 0 approvals)."""
    target = operation.target
    if isinstance(operation, WrapOperation):
        return ContractCall(
            fund=target.fund,
            to=target.wrapped_asset.reference,
            value=operation.amount.amount,
            data=DEPOSIT_SELECTOR,
        )
    data = WITHDRAW_SELECTOR + encode(("uint256",), (operation.amount.amount,)).hex()
    return ContractCall(
        fund=target.fund,
        to=target.wrapped_asset.reference,
        value=0,
        data=data,
    )


def fee_ceiling(config, account: str) -> int:
    admitted = execution_gas(config)
    return 0 if admitted is None else admitted.policy(account).max_transaction_fee.amount


def require_wrap_funding(config, operation: WrapOperation, before: Snapshot) -> None:
    """Refuse a wrap when native balance cannot cover amount + max_transaction_fee."""
    amount, ceiling = operation.amount.amount, fee_ceiling(config, operation.account)
    held, needed = before.native_balance.amount, amount + ceiling
    if held < needed:
        raise DataError(
            "funding_unavailable",
            f"the wallet holds {held} of {operation.amount.asset}, {needed - held} less "
            f"than the {amount} to wrap plus the transaction fee ceiling {ceiling}",
        )


def require_unwrap_funding(operation: UnwrapOperation, before: Snapshot) -> None:
    """Refuse an unwrap when wrapped balance is short or native gas balance is zero."""
    amount, held = operation.amount.amount, before.wrapped_balance.amount
    if held < amount:
        raise DataError(
            "funding_unavailable",
            f"the wallet holds {held} of {operation.amount.asset}, {amount - held} less "
            f"than the {amount} to unwrap",
        )
    if before.native_balance.amount == 0:
        raise DataError(
            "gas_budget",
            f"payer balance is 0 {before.native_balance.asset}; native gas is required to unwrap",
        )


def validate_operation(backend, state, operation: Operation, before: Snapshot) -> None:
    backend.guard()
    if state.mode == "closed":
        raise ValueError("closed deployments cannot execute wrapped-native operations")
    if state.decision is None or operation != plan_operation(
        backend.config, state, state.decision.intent, before
    ):
        raise ValueError("wrapped-native operation differs from its retained decision")
    expected = pinned_identity(operation.target.fund.chain.chain_id)
    if before.contract != expected:
        raise DataError(
            "deployment_changed",
            f"wrapped native contract {expected.address} differs from its verified implementation",
        )
    if isinstance(operation, WrapOperation):
        require_wrap_funding(backend.config, operation, before)
    else:
        require_unwrap_funding(operation, before)


def validate_simulation(operation: Operation, result: str, before: Snapshot) -> None:
    if bytes.fromhex(result[2:]):
        raise DataError("simulation", f"wrapped native {operation.kind} returned unexpected data")


def validate_current(backend, plan, current: Snapshot) -> None:
    operation = plan.operation
    expected = pinned_identity(operation.target.fund.chain.chain_id)
    if current.contract != plan.before.contract or current.contract != expected:
        raise DataError(
            "deployment_changed",
            f"wrapped native contract {expected.address} changed after preparation",
        )
    exposure = backend.retained_fee_exposure(plan) if execution_gas(backend.config) else 0
    fee = plan.gas * plan.gas_price + exposure
    if isinstance(operation, WrapOperation):
        needed = operation.amount.amount + fee
        if current.native_balance.amount < needed:
            raise DataError(
                "precondition_changed",
                "wallet native balance no longer covers wrap amount and transaction fee",
            )
    elif current.wrapped_balance.amount < operation.amount.amount:
        raise DataError(
            "precondition_changed",
            "wallet wrapped token balance decreased below the unwrap amount",
        )


def receipt_flows(receipt: dict, operation: Operation) -> tuple[int, int]:
    """Read and verify the exact wrapped or unwrapped event flow from the mined receipt."""
    network = evm_network(operation.target.fund.chain.chain_id)
    wrapped, unwrapped = wrap_flows(receipt, network, operation.target.fund.address)
    if isinstance(operation, WrapOperation):
        if wrapped != operation.amount.amount or unwrapped != 0:
            raise DataError(
                "receipt", "wrapped native wrap receipt did not emit the requested deposit"
            )
    elif unwrapped != operation.amount.amount or wrapped != 0:
        raise DataError(
            "receipt", "wrapped native unwrap receipt did not emit the requested withdrawal"
        )
    return wrapped, unwrapped


def accounting_issues(
    before: Snapshot, after: Snapshot, wrapped: int, unwrapped: int, gas_paid: int
) -> tuple[str, ...]:
    issues = []
    if after.wrapped_balance.amount != before.wrapped_balance.amount + wrapped - unwrapped:
        issues.append("fund wrapped token balance includes unexplained external movements")
    if after.native_balance.amount != before.native_balance.amount - gas_paid - wrapped + unwrapped:
        issues.append("gas payer native balance includes unexplained external movements")
    return tuple(issues)


def reconcile(backend, pending, receipt: dict, block: Block) -> Outcome:
    operation, before = pending.operation, pending.before
    after = snapshot(backend, operation.allocation, block)
    fees, fee_evidence = charged_fees(backend, pending, receipt, block)
    success = receipt["status"] == "0x1"
    wrapped, unwrapped = receipt_flows(receipt, operation) if success else (0, 0)
    return Outcome(
        decision=pending.decision,
        operation=operation,
        tx_hash=pending.tx_hash,
        nonce=pending.nonce,
        before=before,
        after=after,
        success=success,
        wrapped_amount=wrapped,
        unwrapped_amount=unwrapped,
        gas_paid=fees,
        op_fee_evidence=fee_evidence,
        receipt=receipt,
        call=pending.call,
        execution=pending.execution,
        accounting_issues=accounting_issues(before, after, wrapped, unwrapped, fees.amount),
    )


class WrappedNativeExecution:
    gas_lifecycle = GasLifecycle(kinds={"wrap": KindCounts(entry=1, exit=1)})

    snapshot = staticmethod(snapshot)
    operation = staticmethod(plan_operation)
    call = staticmethod(plan_call)
    validate_operation = staticmethod(validate_operation)
    validate_simulation = staticmethod(validate_simulation)
    validate_current = staticmethod(validate_current)
    reconcile = staticmethod(reconcile)

    @staticmethod
    def validate_config(config) -> None:
        return None

    @staticmethod
    def validate_replacement(config, operation) -> None:
        return None

    @staticmethod
    def requirements(config, account) -> tuple:
        return ()

    @staticmethod
    def entry_transactions(config, account) -> int:
        return 1

    @staticmethod
    def preflight(config, account, observations) -> tuple:
        return ()

    @staticmethod
    def plan_evidence(backend, operation, call, before) -> dict:
        return {}

    @staticmethod
    def current_checks(backend, plan, block=None) -> None:
        return None

    @staticmethod
    def increases_exposure(config, operation) -> bool:
        return isinstance(operation, WrapOperation)
