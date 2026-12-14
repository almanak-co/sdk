"""Offline tests for `almanak ax wrap` and `almanak ax unwrap`.

Covers CLI parsing, strict CAIP-2/CAIP-19 validation, pinned canonical wrapped-native
contract identity verification across all 8 supported chains (direct and EIP-1967 proxy),
preview, execution, balance and fee-ceiling refusals, receipt reconciliation (WETH9
Deposit/Withdrawal and Arbitrum/Robinhood Transfer mint/burn), accounting issues,
public-rpc verification, and durable recovery through `almanak ax recover`.
"""

import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from eth_abi import decode, encode
from eth_account import Account as EthAccount
from eth_utils import keccak

from almanak import ax_actions, ax_wrap, cli
from almanak.caip import ChainId
from almanak.chains import evm_network
from almanak.cli_arguments import build_parser, parse_validated
from almanak.connectors import direct as direct_registry
from almanak.connectors.composition import connector_for, connector_from_wire
from almanak.connectors.direct import ALLOCATION, ActionRequest
from almanak.connectors.target_routing import allocation_connector, target_connector
from almanak.connectors.uniswap_v4 import native_router
from almanak.connectors.wrapped_native import (
    connector as wrapped_connector,
)
from almanak.connectors.wrapped_native import (
    direct as wrapped_direct,
)
from almanak.connectors.wrapped_native import (
    execution as wrapped_execution,
)
from almanak.connectors.wrapped_native import (
    lifecycle as wrapped_lifecycle,
)
from almanak.connectors.wrapped_native import (
    models as wrapped_models,
)
from almanak.connectors.wrapped_native import (
    pins as wrapped_pins,
)
from almanak.gateway.credentials import create_wallet
from almanak.gateway.ethereum import DataError, EthereumReader
from almanak.gateway.permission_models import ContractIdentity
from almanak.gateway.production import ProductionGateway
from almanak.gateway.providers import PUBLIC_RPC, AlchemyProvider, PublicProvider
from almanak.gateway.roles_storage import IMPLEMENTATION_SLOT
from almanak.gateway.wrap_evidence import DEPOSIT, TRANSFER, WITHDRAWAL
from almanak.models import ZERO_ADDRESS, Account, AssetAmount, Block, Chain

AVALANCHE = ChainId("eip155:43114")
ARBITRUM = ChainId("eip155:42161")
ETHEREUM = ChainId("eip155:1")
HYPEREVM = ChainId("eip155:999")

# Deterministic synthetic runtime bytecodes for real keccak verification in offline RPC harness.
DIRECT_CODE = b"\x60\x80\x60\x40\x52\x00"
PROXY_CODE = b"\x36\x3d\x3d\x37\x3d\x3d\x3d\x36\x3d\x73"
IMPL_CODE = b"\x60\x80\x60\x40\x52\x60\x01\x00"
PROXY_CHAINS = frozenset({ARBITRUM, ChainId("eip155:4663")})


@pytest.fixture(autouse=True)
def state_home(tmp_path, monkeypatch):
    """Keep action records and fund claims isolated inside each test's tmp_path."""
    claims = tmp_path / "home/claims"
    monkeypatch.setattr("almanak.state.claims_root", lambda: claims)
    return claims.parent


def parse(*arguments):
    return parse_validated(build_parser(), ["ax", *arguments])


def topic_word(address: str) -> str:
    return "0x" + "0" * 24 + address[2:].lower()


def block_hash(number: int, chain_num: int) -> str:
    return "0x" + keccak(f"block:{chain_num}:{number}".encode()).hex()


def make_pin(chain: ChainId, *, proxy: bool) -> dict:
    token = evm_network(chain).wrapped_native.reference
    if not proxy:
        return {
            "address": token,
            "code_hash": "0x" + keccak(DIRECT_CODE).hex(),
            "implementation": None,
            "implementation_hash": None,
            "implementation_slot": None,
        }
    impl = "0x" + "aa" * 20
    return {
        "address": token,
        "code_hash": "0x" + keccak(PROXY_CODE).hex(),
        "implementation": impl,
        "implementation_hash": "0x" + keccak(IMPL_CODE).hex(),
        "implementation_slot": IMPLEMENTATION_SLOT,
    }


class FakeWrappedChain:
    """Deterministic EVM JSON-RPC backend implementing wrapped-native deposit/withdraw."""

    def __init__(
        self,
        chain: ChainId,
        wallet_address: str,
        *,
        native_balance: int = 5 * 10**18,
        wrapped_balance: int = 2 * 10**18,
        gas_estimate: int = 45_000,
        base_fee: int = 10_000_000_000,
        priority_fee: int = 1_000_000_000,
        revert_receipt: bool = False,
        extra_wrapped_delta: int = 0,
        extra_native_delta: int = 0,
        bad_event_amount: int | None = None,
        return_data: str = "0x",
        mutate_code: bool = False,
        mine_on_send: bool = True,
    ):
        self.chain = chain
        self.network = evm_network(chain)
        self.chain_num = int(chain.reference)
        self.wallet = wallet_address.lower()
        self.token = self.network.wrapped_native.reference
        self.proxy = chain in PROXY_CHAINS
        self.impl = "0x" + "aa" * 20 if self.proxy else None
        self.native_balance = native_balance
        self.wrapped_balance = wrapped_balance
        self.gas_estimate = gas_estimate
        self.base_fee = base_fee
        self.priority_fee = priority_fee
        self.revert_receipt = revert_receipt
        self.extra_wrapped_delta = extra_wrapped_delta
        self.extra_native_delta = extra_native_delta
        self.bad_event_amount = bad_event_amount
        self.return_data = return_data
        self.mutate_code = mutate_code
        self.mine_on_send = mine_on_send

        self.head = 100
        self.finalized = 90
        self.nonce = 0
        self.now = int(time.time())
        self.headers: dict[int, dict] = {}
        self.headers_by_hash: dict[str, dict] = {}
        self.state_by_hash: dict[str, tuple[int, int]] = {}
        self.nonce_by_number: dict[int, int] = {}
        self.nonce_by_hash: dict[str, int] = {}
        self.txs: dict[str, dict] = {}
        self.receipts: dict[str, dict] = {}
        self.block_txs: dict[int, list[dict]] = {}
        self.sent_raw: list[str] = []

        self._record_block(0, self.network.genesis, self.now - 10_000)
        for n in range(self.finalized, self.head + 1):
            ts = self.now - (self.head - n) * 2
            self._record_block(n, block_hash(n, self.chain_num), ts)

    def _record_block(self, number: int, bhash: str, timestamp: int) -> dict:
        parent = (
            "0x" + "00" * 32
            if number == 0
            else self.headers.get(number - 1, {}).get(
                "hash", block_hash(number - 1, self.chain_num)
            )
        )
        header = {
            "number": hex(number),
            "hash": bhash,
            "parentHash": parent,
            "timestamp": hex(timestamp),
            "gasLimit": hex(30_000_000),
            "transactions": self.block_txs.get(number, []),
        }
        self.headers[number] = header
        self.headers_by_hash[bhash] = header
        self.state_by_hash[bhash] = (self.native_balance, self.wrapped_balance)
        self.nonce_by_number[number] = self.nonce
        self.nonce_by_hash[bhash] = self.nonce
        return header

    def _balances_at(self, selector) -> tuple[int, int]:
        if isinstance(selector, dict) and "blockHash" in selector:
            return self.state_by_hash.get(
                selector["blockHash"], (self.native_balance, self.wrapped_balance)
            )
        return self.native_balance, self.wrapped_balance

    def advance_block(self, *, delta_seconds: int = 2) -> dict:
        self.head += 1
        ts = int(self.headers[self.head - 1]["timestamp"], 16) + delta_seconds
        return self._record_block(self.head, block_hash(self.head, self.chain_num), ts)

    def mine_foreign_nonce(self, nonce: int, *, final_age_seconds: int = 3600) -> tuple[str, dict]:
        """Mine a foreign transaction from the wallet at `nonce` and finalize it."""
        self.head += 1
        foreign_hash = "0x" + keccak(f"foreign:{nonce}:{self.head}".encode()).hex()
        tx = {
            "hash": foreign_hash,
            "from": self.wallet,
            "to": self.wallet,
            "nonce": hex(nonce),
            "value": "0x0",
            "input": "0x",
        }
        self.block_txs[self.head] = [tx]
        self.nonce = max(self.nonce, nonce + 1)
        ts = self.now - final_age_seconds
        mined = self._record_block(self.head, block_hash(self.head, self.chain_num), ts)
        self.finalized = self.head
        # Advance head to current wall time so finality_margin_seconds is satisfied.
        self.head += 1
        self._record_block(self.head, block_hash(self.head, self.chain_num), self.now)
        return foreign_hash, mined

    def mine_pending(self, tx_hash: str) -> dict:
        """Mine a previously submitted transaction and update balances + receipt."""
        tx = self.txs[tx_hash]
        gas_used = self.gas_estimate
        gas_price = int(tx["gasPrice"], 16)
        gas_paid = gas_used * gas_price
        value = int(tx["value"], 16)
        data = bytes.fromhex(tx["input"][2:])
        logs: list[dict] = []

        if not self.revert_receipt:
            if data[:4] == bytes.fromhex(wrapped_execution.DEPOSIT_SELECTOR[2:]):
                amount = value
                self.native_balance = (
                    self.native_balance - gas_paid - amount + self.extra_native_delta
                )
                self.wrapped_balance = self.wrapped_balance + amount + self.extra_wrapped_delta
                emitted = amount if self.bad_event_amount is None else self.bad_event_amount
                logs = self._wrap_logs(emitted)
            else:
                (amount,) = decode(("uint256",), data[4:])
                self.native_balance = (
                    self.native_balance - gas_paid + amount + self.extra_native_delta
                )
                self.wrapped_balance = self.wrapped_balance - amount + self.extra_wrapped_delta
                emitted = amount if self.bad_event_amount is None else self.bad_event_amount
                logs = self._unwrap_logs(emitted)
        else:
            self.native_balance -= gas_paid

        self.nonce = max(self.nonce, int(tx["nonce"], 16) + 1)
        header = self.advance_block()
        receipt = {
            "transactionHash": tx_hash,
            "blockHash": header["hash"],
            "blockNumber": header["number"],
            "from": tx["from"],
            "to": tx["to"],
            "status": "0x0" if self.revert_receipt else "0x1",
            "gasUsed": hex(gas_used),
            "effectiveGasPrice": hex(gas_price),
            "logs": logs,
        }
        self.receipts[tx_hash] = receipt
        return receipt

    def _wrap_logs(self, amount: int) -> list[dict]:
        encoded = "0x" + encode(("uint256",), (amount,)).hex()
        if self.network.wrapping_emits_transfer:
            return [
                {
                    "address": self.token,
                    "topics": [TRANSFER, topic_word(ZERO_ADDRESS), topic_word(self.wallet)],
                    "data": encoded,
                }
            ]
        return [
            {"address": self.token, "topics": [DEPOSIT, topic_word(self.wallet)], "data": encoded}
        ]

    def _unwrap_logs(self, amount: int) -> list[dict]:
        encoded = "0x" + encode(("uint256",), (amount,)).hex()
        if self.network.wrapping_emits_transfer:
            return [
                {
                    "address": self.token,
                    "topics": [TRANSFER, topic_word(self.wallet), topic_word(ZERO_ADDRESS)],
                    "data": encoded,
                }
            ]
        return [
            {
                "address": self.token,
                "topics": [WITHDRAWAL, topic_word(self.wallet)],
                "data": encoded,
            }
        ]

    def _rpc_block_by_number(self, params: list) -> dict:
        tag, full = params[0], bool(params[1]) if len(params) > 1 else False
        number = (
            self.head if tag == "latest" else self.finalized if tag == "finalized" else int(tag, 16)
        )
        header = dict(self.headers[number])
        if not full:
            header["transactions"] = [t["hash"] for t in header["transactions"]]
        return header

    def _rpc_code(self, params: list) -> str:
        addr = params[0].lower()
        if addr == self.token:
            if self.mutate_code:
                return "0x6000"
            return "0x" + (PROXY_CODE if self.proxy else DIRECT_CODE).hex()
        if self.proxy and addr == self.impl:
            return "0x" + IMPL_CODE.hex()
        return "0x"

    def _rpc_storage(self, params: list) -> str:
        addr, slot = params[0].lower(), int(params[1], 16)
        if self.proxy and addr == self.token and slot == IMPLEMENTATION_SLOT:
            return topic_word(self.impl)
        return "0x" + "00" * 32

    def _rpc_call(self, params: list) -> str:
        tx, selector = params[0], params[1]
        data = tx["data"].lower()
        _, wrapped = self._balances_at(selector)
        if data.startswith("0x70a08231"):
            return "0x" + encode(("uint256",), (wrapped,)).hex()
        if data == wrapped_execution.DEPOSIT_SELECTOR or data.startswith(
            wrapped_execution.WITHDRAW_SELECTOR
        ):
            return self.return_data
        raise AssertionError(f"unexpected eth_call: {tx}")

    def _rpc_tx_count(self, params: list) -> str:
        selector = params[1]
        if isinstance(selector, dict) and "blockHash" in selector:
            return hex(self.nonce_by_hash.get(selector["blockHash"], 0))
        if isinstance(selector, str) and selector.startswith("0x"):
            return hex(self.nonce_by_number.get(int(selector, 16), 0))
        return hex(self.nonce)

    def _rpc_fee_history(self, params: list) -> dict:
        number = int(params[1], 16)
        return {
            "oldestBlock": hex(number),
            "baseFeePerGas": [hex(self.base_fee), hex(self.base_fee)],
            "reward": [[hex(self.priority_fee)]],
        }

    def _rpc_send_raw(self, params: list) -> str:
        raw_hex = params[0]
        self.sent_raw.append(raw_hex)
        raw = bytes.fromhex(raw_hex[2:])
        tx_hash = "0x" + keccak(raw).hex()
        decoded = decode_legacy_tx(raw)
        decoded["hash"] = tx_hash
        self.txs[tx_hash] = decoded
        if self.mine_on_send:
            self.mine_pending(tx_hash)
        return tx_hash

    def rpc(self, method: str, params: list):
        handlers = {
            "eth_chainId": lambda _: hex(self.chain_num),
            "web3_clientVersion": lambda _: "Geth/v1.14.0-stable/linux-amd64/go1.22",
            "eth_blockNumber": lambda _: hex(self.head),
            "eth_getBlockByNumber": self._rpc_block_by_number,
            "eth_getBlockByHash": lambda p: dict(self.headers_by_hash[p[0]]),
            "eth_getCode": self._rpc_code,
            "eth_getStorageAt": self._rpc_storage,
            "eth_getBalance": lambda p: hex(self._balances_at(p[1])[0]),
            "eth_call": self._rpc_call,
            "eth_estimateGas": lambda _: hex(self.gas_estimate),
            "eth_getTransactionCount": self._rpc_tx_count,
            "eth_feeHistory": self._rpc_fee_history,
            "eth_gasPrice": lambda _: hex(self.base_fee + self.priority_fee),
            "eth_sendRawTransaction": self._rpc_send_raw,
            "eth_getTransactionByHash": lambda p: self.txs.get(p[0]),
            "eth_getTransactionReceipt": lambda p: self.receipts.get(p[0]),
        }
        if method not in handlers:
            raise AssertionError(f"unexpected RPC method: {method} {params}")
        return handlers[method](params)


def decode_legacy_tx(raw: bytes) -> dict:
    import rlp

    items = rlp.decode(raw)
    nonce, gas_price, gas, to, value, data = items[:6]
    sender = EthAccount.recover_transaction(raw).lower()
    return {
        "from": sender,
        "to": "0x" + to.hex(),
        "nonce": hex(int.from_bytes(nonce, "big")),
        "gasPrice": hex(int.from_bytes(gas_price, "big")),
        "gas": hex(int.from_bytes(gas, "big")),
        "value": hex(int.from_bytes(value, "big")),
        "input": "0x" + data.hex(),
    }


def install_fake_chain(monkeypatch, chain: ChainId, fake: FakeWrappedChain) -> None:
    """Patch pinned wrapped-native bytecode hash to match FakeWrappedChain and route RPC calls."""
    patched_routes = {
        str(c): {**entry, "wrapped_native": make_pin(c, proxy=c in PROXY_CHAINS)}
        for c, entry in ((ChainId(k), v) for k, v in native_router.routes().items())
    }
    wrapped_pins.supported_chains.cache_clear()
    wrapped_pins.pinned_identity.cache_clear()
    monkeypatch.setattr(wrapped_pins, "routes", lambda: patched_routes)

    def rpc(self, method, params, *, allow_none=False):
        result = fake.rpc(method, params)
        if result is None and not allow_none:
            raise DataError("unavailable", f"{method}: no result")
        return result

    monkeypatch.setattr(EthereumReader, "_rpc", rpc)
    # Force sequential reads so fake._rpc handles every call uniformly.
    monkeypatch.setattr("almanak.gateway.execution.can_batch_reads", lambda reader: False)


@pytest.fixture(scope="module")
def wallet_dir(tmp_path_factory):
    directory = tmp_path_factory.mktemp("wallet_fixture") / "wallet"
    created = create_wallet(directory, "operator", generate_password=True)
    return directory, created


@pytest.fixture
def env_file(tmp_path):
    path = tmp_path / "operator.env"
    path.write_text("ALCHEMY_API_KEY=test-key\n")
    return path


# ---------------------------------------------------------------------------
# 1. CLI parsing & validation
# ---------------------------------------------------------------------------


def test_cli_parses_wrap_and_unwrap_with_env_file_or_public_rpc():
    wrap = parse(
        "wrap",
        "--chain",
        "eip155:43114",
        "--amount",
        "100000000000000000",
        "--wallet",
        "wallet",
        "--public-rpc",
        "publicnode",
        "--max-gas-price-wei",
        "50000000000",
        "--max-transaction-fee",
        "5000000000000000",
    )
    assert (wrap.product, wrap.ax_command, wrap.chain, wrap.amount, wrap.execute) == (
        "operator-wrap",
        "wrap",
        "eip155:43114",
        10**17,
        False,
    )
    assert wrap.public_rpc == "publicnode" and wrap.env_file is None

    unwrap = parse(
        "unwrap",
        "--chain",
        "eip155:43114",
        "--amount",
        "500",
        "--wallet",
        "wallet",
        "--env-file",
        ".env",
        "--max-gas-price-wei",
        "50000000000",
        "--max-transaction-fee",
        "5000000000000000",
        "--max-gas-limit",
        "120000",
        "--execute",
    )
    assert (
        unwrap.product,
        unwrap.ax_command,
        unwrap.amount,
        unwrap.max_gas_limit,
        unwrap.execute,
    ) == (
        "operator-wrap",
        "unwrap",
        500,
        120_000,
        True,
    )


@pytest.mark.parametrize(
    "bad_args",
    [
        # Missing amount or zero amount
        (
            "wrap",
            "--chain",
            "eip155:43114",
            "--wallet",
            "w",
            "--env-file",
            ".env",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        (
            "wrap",
            "--chain",
            "eip155:43114",
            "--amount",
            "0",
            "--wallet",
            "w",
            "--env-file",
            ".env",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        (
            "unwrap",
            "--chain",
            "eip155:43114",
            "--amount",
            "-5",
            "--wallet",
            "w",
            "--env-file",
            ".env",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        # Bare numeric chain ID refused
        (
            "wrap",
            "--chain",
            "43114",
            "--amount",
            "10",
            "--wallet",
            "w",
            "--env-file",
            ".env",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        # HyperEVM excluded from public-rpc
        (
            "wrap",
            "--chain",
            "eip155:999",
            "--amount",
            "10",
            "--wallet",
            "w",
            "--public-rpc",
            "publicnode",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        # Unlisted public-rpc for chain
        (
            "wrap",
            "--chain",
            "eip155:43114",
            "--amount",
            "10",
            "--wallet",
            "w",
            "--public-rpc",
            "base",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        # Both transports or neither
        (
            "wrap",
            "--chain",
            "eip155:43114",
            "--amount",
            "10",
            "--wallet",
            "w",
            "--env-file",
            ".env",
            "--public-rpc",
            "publicnode",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        (
            "wrap",
            "--chain",
            "eip155:43114",
            "--amount",
            "10",
            "--wallet",
            "w",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
        # No --connector flag accepted
        (
            "wrap",
            "--connector",
            "uniswap_v3",
            "--chain",
            "eip155:43114",
            "--amount",
            "10",
            "--wallet",
            "w",
            "--env-file",
            ".env",
            "--max-gas-price-wei",
            "1",
            "--max-transaction-fee",
            "1",
        ),
    ],
)
def test_cli_refuses_invalid_wrap_arguments(bad_args, capsys):
    with pytest.raises(SystemExit):
        parse(*bad_args)
    capsys.readouterr()


def test_command_refuses_unsupported_chain_before_reading_wallet(monkeypatch):
    def unreachable(*_args, **_kwargs):
        raise AssertionError("should have refused before reading wallet or transport")

    monkeypatch.setattr(ax_actions, "read_wallet", unreachable)
    monkeypatch.setattr(ax_actions, "transport", unreachable)
    args = parse(
        "wrap",
        "--chain",
        "eip155:999",
        "--amount",
        "100",
        "--wallet",
        "wallet",
        "--env-file",
        ".env",
        "--max-gas-price-wei",
        "10",
        "--max-transaction-fee",
        "100",
    )
    with pytest.raises(ValueError, match="no verified wrapped-native contract pin for eip155:999"):
        ax_wrap.command(args)


def test_cli_dispatch_and_interrupted_message_for_operator_wrap(monkeypatch):
    called = []
    monkeypatch.setattr(ax_wrap, "command", lambda args: called.append(args.ax_command) or 0)
    args = SimpleNamespace(product="operator-wrap", ax_command="wrap")
    assert cli.dispatch(args) == 0
    assert called == ["wrap"]
    assert "read the position before acting again" in cli.interrupted_message(args)


# ---------------------------------------------------------------------------
# 2. All supported chains, pins, and contract verification
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "chain_str",
    [
        "eip155:1",
        "eip155:43114",
        "eip155:8453",
        "eip155:42161",
        "eip155:56",
        "eip155:10",
        "eip155:137",
        "eip155:4663",
    ],
)
def test_every_supported_chain_has_consistent_pin_and_public_rpc(chain_str):
    wrapped_pins.supported_chains.cache_clear()
    wrapped_pins.pinned_identity.cache_clear()
    chain = ChainId(chain_str)
    assert chain in wrapped_pins.supported_chains()
    pin = wrapped_pins.pinned_identity(chain)
    network = evm_network(chain)
    assert pin.address == network.wrapped_native.reference
    assert pin.code_hash.startswith("0x")
    # Proxy chains (Arbitrum, Robinhood) pin EIP-1967 implementation + code hash.
    if chain in PROXY_CHAINS:
        assert pin.implementation is not None
        assert pin.implementation_hash is not None
        assert pin.implementation_slot == IMPLEMENTATION_SLOT
    else:
        assert pin.implementation is None
    # Every supported wrap chain has at least one reviewed public RPC endpoint.
    assert any(chain in chains for chains in PUBLIC_RPC.values())


def test_pinned_identity_refuses_mismatched_network_address(monkeypatch):
    bad = {
        "eip155:1": {
            "wrapped_native": {
                "address": "0x" + "11" * 20,
                "code_hash": "0x" + "22" * 32,
                "implementation": None,
                "implementation_hash": None,
                "implementation_slot": None,
            }
        }
    }
    wrapped_pins.pinned_identity.cache_clear()
    monkeypatch.setattr(wrapped_pins, "routes", lambda: bad)
    with pytest.raises(ValueError, match="differs from network"):
        wrapped_pins.pinned_identity(ETHEREUM)
    wrapped_pins.pinned_identity.cache_clear()


def test_verify_wrapped_native_refuses_mutated_empty_and_proxy_mismatch(monkeypatch, wallet_dir):
    _, created = wallet_dir
    for chain in (AVALANCHE, ARBITRUM):
        fake = FakeWrappedChain(chain, created["address"])
        install_fake_chain(monkeypatch, chain, fake)
        c = Chain(chain_id=chain, environment="mainnet")
        with EthereumReader(c, "https://rpc.example") as reader:
            block = reader.pin_block("latest")
            verified = wrapped_pins.verify_wrapped_native(reader, chain, block)
            assert verified == wrapped_pins.pinned_identity(chain)

            # Mutated bytecode refuses with deployment_changed.
            fake.mutate_code = True
            with pytest.raises(DataError, match="differs from its verified implementation") as exc:
                wrapped_pins.verify_wrapped_native(reader, chain, block)
            assert exc.value.kind == "deployment_changed"

    # Empty contract code refuses with deployment_changed (authority error converted).
    fake = FakeWrappedChain(AVALANCHE, created["address"])
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    orig = fake.rpc

    def empty_code(method, params):
        if method == "eth_getCode":
            return "0x"
        return orig(method, params)

    fake.rpc = empty_code
    with EthereumReader(
        Chain(chain_id=AVALANCHE, environment="mainnet"), "https://rpc.example"
    ) as reader:
        block = reader.pin_block("latest")
        with pytest.raises(DataError, match="failed verification") as exc:
            wrapped_pins.verify_wrapped_native(reader, AVALANCHE, block)
        assert exc.value.kind == "deployment_changed"

    # Non-authority RPC error propagates unchanged.
    def transport_err(method, params):
        if method == "eth_getCode":
            raise DataError("transport", "boom")
        return orig(method, params)

    fake.rpc = transport_err
    with EthereumReader(
        Chain(chain_id=AVALANCHE, environment="mainnet"), "https://rpc.example"
    ) as reader:
        block = reader.pin_block("latest")
        with pytest.raises(DataError, match="boom") as exc:
            wrapped_pins.verify_wrapped_native(reader, AVALANCHE, block)
        assert exc.value.kind == "transport"


# ---------------------------------------------------------------------------
# 3. Selectors, calldata encoding, and zero approvals
# ---------------------------------------------------------------------------


def test_calldata_selectors_and_values_match_canonical_weth9_abi():
    assert wrapped_execution.DEPOSIT_SELECTOR == "0x" + keccak(text="deposit()")[:4].hex()
    assert wrapped_execution.WITHDRAW_SELECTOR == "0x" + keccak(text="withdraw(uint256)")[:4].hex()

    chain = Chain(chain_id=AVALANCHE, environment="mainnet")
    network = evm_network(AVALANCHE)
    wrapped_pins.pinned_identity.cache_clear()
    target = wrapped_models.Target(
        allocation=ALLOCATION,
        account="operator",
        fund=Account(chain=chain, address="0x" + "11" * 20),
        native_asset=network.native_asset,
        wrapped_asset=network.wrapped_native,
        contract=wrapped_pins.pinned_identity(AVALANCHE),
    )
    wrap_op = wrapped_models.WrapOperation(
        account="operator",
        allocation=ALLOCATION,
        target=target,
        amount=AssetAmount(asset=network.native_asset, amount=12345),
    )
    wrap_call = wrapped_execution.plan_call(None, wrap_op)
    assert wrap_call.to == network.wrapped_native.reference
    assert wrap_call.value == 12345
    assert wrap_call.data == "0xd0e30db0"

    unwrap_op = wrapped_models.UnwrapOperation(
        account="operator",
        allocation=ALLOCATION,
        target=target,
        amount=AssetAmount(asset=network.wrapped_native, amount=67890),
    )
    unwrap_call = wrapped_execution.plan_call(None, unwrap_op)
    assert unwrap_call.to == network.wrapped_native.reference
    assert unwrap_call.value == 0
    assert unwrap_call.data == "0x2e1a7d4d" + encode(("uint256",), (67890,)).hex()


# ---------------------------------------------------------------------------
# 4. End-to-end preview, execute, public-rpc, balance refusals, all chains
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "chain",
    [
        AVALANCHE,
        ARBITRUM,
        ETHEREUM,
        ChainId("eip155:56"),
        ChainId("eip155:137"),
        ChainId("eip155:4663"),
    ],
)
def test_end_to_end_wrap_preview_and_execute_across_chains(
    monkeypatch, wallet_dir, env_file, capsys, chain
):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(
        chain, created["address"], native_balance=5 * 10**18, wrapped_balance=10**18
    )
    install_fake_chain(monkeypatch, chain, fake)
    amount = 5 * 10**17

    # Preview via --public-rpc (or --env-file): signs nothing, lists single step.
    rpc_name = next(name for name, chains in PUBLIC_RPC.items() if chain in chains)
    preview_args = parse(
        "wrap",
        "--chain",
        str(chain),
        "--amount",
        str(amount),
        "--wallet",
        str(wdir),
        "--public-rpc",
        rpc_name,
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        "50000000000000000",
    )
    assert ax_wrap.command(preview_args) == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["action"] == "wrap"
    assert preview["executed"] is False
    assert preview["steps"] == ["wrap"]
    assert preview["first_step"]["operation"]["kind"] == "wrap"
    assert preview["first_step"]["to"] == evm_network(chain).wrapped_native.reference
    assert preview["position_before"]["native"] == {
        "asset": str(evm_network(chain).native_asset),
        "amount": str(5 * 10**18),
    }
    assert preview["position_before"]["wrapped"] == {
        "asset": str(evm_network(chain).wrapped_native),
        "amount": str(10**18),
    }
    assert fake.sent_raw == []
    assert ax_actions.kept_records() == []

    # Execute via --env-file: signs real tx, broadcasts, reconciles wrap event and balances.
    exec_args = parse(
        "wrap",
        "--chain",
        str(chain),
        "--amount",
        str(amount),
        "--wallet",
        str(wdir),
        "--env-file",
        str(env_file),
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        "50000000000000000",
        "--execute",
    )
    assert ax_wrap.command(exec_args) == 0
    done = json.loads(capsys.readouterr().out)
    assert done["executed"] is True and done["completed"] is True
    assert len(done["outcomes"]) == 1
    assert done["outcomes"][0]["operation"] == "wrap"
    assert done["outcomes"][0]["success"] is True
    assert "accounting_issues" not in done["outcomes"][0]
    assert done["position_after"]["wrapped"]["amount"] == str(10**18 + amount)
    assert int(done["position_after"]["native"]["amount"]) < 5 * 10**18 - amount
    assert ax_actions.kept_records() == []


@pytest.mark.parametrize("chain", [AVALANCHE, ARBITRUM])
def test_end_to_end_unwrap_preview_and_execute(monkeypatch, wallet_dir, capsys, chain):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(
        chain, created["address"], native_balance=10**18, wrapped_balance=2 * 10**18
    )
    install_fake_chain(monkeypatch, chain, fake)
    rpc_name = next(name for name, chains in PUBLIC_RPC.items() if chain in chains)
    amount = 7 * 10**17

    exec_args = parse(
        "unwrap",
        "--chain",
        str(chain),
        "--amount",
        str(amount),
        "--wallet",
        str(wdir),
        "--public-rpc",
        rpc_name,
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        "50000000000000000",
        "--execute",
    )
    assert ax_wrap.command(exec_args) == 0
    done = json.loads(capsys.readouterr().out)
    assert done["action"] == "unwrap"
    assert done["executed"] is True and done["completed"] is True
    assert done["steps"] == ["unwrap"]
    assert done["outcomes"][0]["operation"] == "unwrap"
    assert done["outcomes"][0]["success"] is True
    assert "accounting_issues" not in done["outcomes"][0]
    assert done["position_after"]["wrapped"]["amount"] == str(2 * 10**18 - amount)
    assert int(done["position_after"]["native"]["amount"]) > 10**18
    assert ax_actions.kept_records() == []


def test_wrap_refuses_when_native_balance_cannot_cover_amount_plus_fee_ceiling(
    monkeypatch, wallet_dir
):
    wdir, created = wallet_dir
    # Holds 1.005 AVAX, asks to wrap 1.0 AVAX with 0.01 AVAX max fee -> shortfall 0.005 AVAX.
    fake = FakeWrappedChain(AVALANCHE, created["address"], native_balance=1_005 * 10**15)
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    args = parse(
        "wrap",
        "--chain",
        "eip155:43114",
        "--amount",
        str(10**18),
        "--wallet",
        str(wdir),
        "--public-rpc",
        "publicnode",
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        str(10**16),
    )
    with pytest.raises(DataError, match="less than the 1000000000000000000 to wrap") as exc:
        ax_wrap.command(args)
    assert exc.value.kind == "funding_unavailable"
    assert fake.sent_raw == []


def test_unwrap_refuses_when_wrapped_balance_short_or_native_gas_zero(monkeypatch, wallet_dir):
    wdir, created = wallet_dir
    # Short wrapped balance
    fake = FakeWrappedChain(
        AVALANCHE, created["address"], native_balance=10**18, wrapped_balance=500
    )
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    args = parse(
        "unwrap",
        "--chain",
        "eip155:43114",
        "--amount",
        "1000",
        "--wallet",
        str(wdir),
        "--public-rpc",
        "publicnode",
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        str(10**16),
    )
    with pytest.raises(DataError, match="500 less than the 1000 to unwrap") as exc:
        ax_wrap.command(args)
    assert exc.value.kind == "funding_unavailable"

    # Zero native balance for gas
    fake.wrapped_balance = 2000
    fake.native_balance = 0
    fake.advance_block()
    with pytest.raises(DataError, match="native gas is required to unwrap") as exc:
        ax_wrap.command(args)
    assert exc.value.kind == "gas_budget"


def test_reverted_wrap_reports_failure_and_exits_one(monkeypatch, wallet_dir, capsys):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"], revert_receipt=True)
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    args = parse(
        "wrap",
        "--chain",
        "eip155:43114",
        "--amount",
        str(10**17),
        "--wallet",
        str(wdir),
        "--public-rpc",
        "publicnode",
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        str(5 * 10**16),
        "--execute",
    )
    assert ax_wrap.command(args) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["executed"] is True and out["completed"] is False
    assert out["outcomes"][0]["success"] is False
    assert out["position_after"]["wrapped"]["amount"] == out["position_before"]["wrapped"]["amount"]


def test_accounting_issues_and_receipt_and_simulation_checks(monkeypatch, wallet_dir, capsys):
    wdir, created = wallet_dir
    # Unexplained external wrapped and native movement recorded in accounting_issues.
    fake = FakeWrappedChain(
        AVALANCHE, created["address"], extra_wrapped_delta=7, extra_native_delta=9
    )
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    args = parse(
        "wrap",
        "--chain",
        "eip155:43114",
        "--amount",
        str(10**17),
        "--wallet",
        str(wdir),
        "--public-rpc",
        "publicnode",
        "--max-gas-price-wei",
        "100000000000",
        "--max-transaction-fee",
        str(5 * 10**16),
        "--execute",
    )
    assert ax_wrap.command(args) == 0
    out = json.loads(capsys.readouterr().out)
    assert len(out["outcomes"][0]["accounting_issues"]) == 2

    # Simulation returning unexpected bytes refuses.
    fake2 = FakeWrappedChain(AVALANCHE, created["address"], return_data="0x01")
    install_fake_chain(monkeypatch, AVALANCHE, fake2)
    with pytest.raises(DataError, match="returned unexpected data") as exc:
        ax_wrap.command(args)
    assert exc.value.kind == "simulation"

    # Receipt emitting wrong deposit amount refuses during reconciliation and keeps the record.
    fake3 = FakeWrappedChain(AVALANCHE, created["address"], bad_event_amount=1)
    install_fake_chain(monkeypatch, AVALANCHE, fake3)
    assert ax_wrap.command(args) == 1
    refused_out = json.loads(capsys.readouterr().out)
    assert refused_out["completed"] is False
    assert refused_out["refused"]["kind"] == "receipt"
    assert "did not emit the requested deposit" in refused_out["refused"]["message"]
    assert "record_kept" in refused_out


# ---------------------------------------------------------------------------
# 5. Recovery (`ax recover`), consumed nonce drop, and signed_attempt_unsendable
# ---------------------------------------------------------------------------


def test_interrupted_wrap_keeps_record_and_ax_recover_resolves_it(
    monkeypatch, wallet_dir, env_file, capsys
):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"], mine_on_send=False)
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = AlchemyProvider(
        kind="alchemy", network="avax-mainnet", api_key_env="ALCHEMY_API_KEY"
    )
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(AVALANCHE, wallet, provider, "https://rpc.example", limits)

    # Stop right after signing and broadcasting (before the transaction is mined).
    from almanak.operator_runtime import OperatorRuntime

    ticks = 0
    orig_tick = OperatorRuntime.held_tick

    def stop_once_sent(self):
        nonlocal ticks
        done = orig_tick(self)
        ticks += 1
        if fake.sent_raw and self.journal.load().pending is not None:
            raise KeyboardInterrupt
        return done

    monkeypatch.setattr(OperatorRuntime, "held_tick", stop_once_sent)
    backend = ProductionGateway(
        config, "https://rpc.example", Path(wallet["keystores"]), Path(wallet["password_file"])
    )
    try:
        with pytest.raises(KeyboardInterrupt):
            ax_actions.run(config, backend, ActionRequest("wrap", 10**17), execute=True)
    finally:
        backend.close()

    kept = ax_actions.kept_records()
    assert len(kept) == 1
    record_path = Path(kept[0]["path"])
    assert kept[0]["chain"] == "eip155:43114"
    assert kept[0]["unresolved"]["operation"] == "wrap"
    tx_hash = kept[0]["unresolved"]["transaction"]

    # Now mine the pending transaction and recover through `ax_actions.recover_command`.
    monkeypatch.setattr(OperatorRuntime, "held_tick", orig_tick)
    fake.mine_pending(tx_hash)
    recover_args = parse("recover", "--record", str(record_path), "--env-file", str(env_file))
    assert ax_actions.recover_command(recover_args) == 0
    recovered = json.loads(capsys.readouterr().out)
    assert recovered["resolved"] is True
    assert recovered["outcomes"][0]["operation"] == "wrap"
    assert recovered["outcomes"][0]["success"] is True
    assert recovered["position_after"]["wrapped"]["amount"] == str(2 * 10**18 + 10**17)
    assert ax_actions.kept_records() == []


def test_recover_drops_wrap_step_when_nonce_consumed_by_final_tx(monkeypatch, wallet_dir, capsys):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"], mine_on_send=False)
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = PublicProvider(kind="public_rpc", name="publicnode")
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(
        AVALANCHE,
        wallet,
        provider,
        "https://avalanche-c-chain-rpc.publicnode.com",
        limits,
        public=True,
    )

    from almanak.operator_runtime import OperatorRuntime

    orig_tick = OperatorRuntime.held_tick

    def stop_once_sent(self):
        done = orig_tick(self)
        if fake.sent_raw and self.journal.load().pending is not None:
            raise KeyboardInterrupt
        return done

    monkeypatch.setattr(OperatorRuntime, "held_tick", stop_once_sent)
    backend = ProductionGateway(
        config,
        "https://avalanche-c-chain-rpc.publicnode.com",
        Path(wallet["keystores"]),
        Path(wallet["password_file"]),
    )
    try:
        with pytest.raises(KeyboardInterrupt):
            ax_actions.run(config, backend, ActionRequest("wrap", 10**17), execute=True)
    finally:
        backend.close()

    (kept,) = ax_actions.kept_records()
    record_path = Path(kept["path"])

    # Drop the pending tx from provider memory and mine a final foreign tx at nonce 0.
    fake.txs.clear()
    foreign_hash, _ = fake.mine_foreign_nonce(0, final_age_seconds=120)
    monkeypatch.setattr(OperatorRuntime, "held_tick", orig_tick)

    recover_args = parse("recover", "--record", str(record_path), "--public-rpc", "publicnode")
    assert ax_actions.recover_command(recover_args) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["resolved"] is True
    assert result["released_consumed_nonce"][0]["consumed_by"]["transaction"] == foreign_hash
    assert ax_actions.kept_records() == []


def test_maybe_sent_unwrap_failing_current_validation_stops_as_unsendable(monkeypatch, wallet_dir):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"], mine_on_send=False)
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = PublicProvider(kind="public_rpc", name="publicnode")
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(
        AVALANCHE,
        wallet,
        provider,
        "https://avalanche-c-chain-rpc.publicnode.com",
        limits,
        public=True,
    )

    from almanak.operator_runtime import OperatorRuntime

    orig_tick = OperatorRuntime.held_tick

    def stop_once_sent(self):
        done = orig_tick(self)
        if fake.sent_raw and self.journal.load().pending is not None:
            raise KeyboardInterrupt
        return done

    monkeypatch.setattr(OperatorRuntime, "held_tick", stop_once_sent)
    backend = ProductionGateway(
        config,
        "https://avalanche-c-chain-rpc.publicnode.com",
        Path(wallet["keystores"]),
        Path(wallet["password_file"]),
    )
    try:
        with pytest.raises(KeyboardInterrupt):
            ax_actions.run(config, backend, ActionRequest("unwrap", 10**17), execute=True)
    finally:
        backend.close()

    (kept,) = ax_actions.kept_records()
    record_path = Path(kept["path"])

    # Provider dropped tx and wallet wrapped balance fell below the unwrap amount while gas
    # payer balance still covers fees; unwrap has no calldata deadline -> signed_attempt_unsendable.
    fake.txs.clear()
    fake.wrapped_balance = 0
    fake.advance_block()
    monkeypatch.setattr(OperatorRuntime, "held_tick", orig_tick)

    def backend_for(cfg):
        return ProductionGateway(cfg, "https://avalanche-c-chain-rpc.publicnode.com")

    recovered = ax_actions.recover(record_path, backend_for)
    assert recovered["resolved"] is False
    assert recovered["refused"]["kind"] == "signed_attempt_unsendable"


# ---------------------------------------------------------------------------
# 6. Direct model, validation, routing, and edge-case coverage
# ---------------------------------------------------------------------------


def test_wrapped_native_models_validators_routing_and_helpers(monkeypatch, wallet_dir):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"])
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = PublicProvider(kind="public_rpc", name="publicnode")
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(
        AVALANCHE,
        wallet,
        provider,
        "https://avalanche-c-chain-rpc.publicnode.com",
        limits,
        public=True,
    )

    # Connector dispatch & target routing
    assert connector_for(config).codec.config is wrapped_models.Config
    assert (
        connector_from_wire({"connector": "wrapped_native"}).codec.config is wrapped_models.Config
    )
    assert str(allocation_connector(config.allocations[0])) == "wrapped_native"
    assert str(target_connector(config.target(ALLOCATION))) == "wrapped_native"
    assert direct_registry.binding_for(config) is wrapped_direct.DIRECT

    # Projection report
    cap = wrapped_models.declared(config)
    cp = wrapped_lifecycle.WrappedNativeLifecycle.initial(config, None, cap, None)
    report = wrapped_connector.WrappedNativeProjection.dashboard(cp)
    assert report["connector"] == "wrapped_native" and report["outcomes"] == 0

    # Capability checks
    wrapped_models.validate(config, cap)
    with pytest.raises(ValueError, match="differ from authoritative"):
        wrapped_models.validate(config, wrapped_models.Capabilities(requirements=()))
    with pytest.raises(ValueError, match="requires exactly one retained capability"):
        wrapped_models.admit(
            wrapped_models.Capabilities(requirements=()), config.wrap(ALLOCATION, 1)
        )
    with pytest.raises(ValueError, match="outside wrapped-native capability"):
        wrapped_models.admit(cap, SimpleNamespace(target=config.target(ALLOCATION)))

    # Direct intent / position helpers
    assert wrapped_direct.position(cp) == {"native": None, "wrapped": None}
    with pytest.raises(ValueError, match="requires --amount"):
        wrapped_direct.intent(config, (), ActionRequest("wrap"))
    with pytest.raises(ValueError, match="unsupported wrapped-native action"):
        wrapped_direct.intent(config, (), ActionRequest("supply", 1))

    # Unknown allocation
    with pytest.raises(ValueError, match="unknown allocation"):
        config.allocation("other")

    # Execution validation helpers
    exec_adapter = wrapped_execution.WrappedNativeExecution
    assert exec_adapter.validate_config(config) is None
    assert exec_adapter.validate_replacement(config, None) is None
    assert exec_adapter.requirements(config, "operator") == ()
    assert exec_adapter.entry_transactions(config, "operator") == 1
    assert exec_adapter.preflight(config, "operator", ()) == ()
    assert exec_adapter.plan_evidence(None, None, None, None) == {}
    assert exec_adapter.current_checks(None, None) is None
    assert (
        exec_adapter.increases_exposure(
            config, wrapped_execution.plan_operation(config, cp, config.wrap(ALLOCATION, 1), None)
        )
        is True
    )
    assert (
        exec_adapter.increases_exposure(
            config, wrapped_execution.plan_operation(config, cp, config.unwrap(ALLOCATION, 1), None)
        )
        is False
    )
    with pytest.raises(ValueError, match="unsupported wrapped-native intent"):
        wrapped_execution.plan_operation(
            config, cp, SimpleNamespace(target=config.target(ALLOCATION)), None
        )

    # Lifecycle checks
    lc = wrapped_lifecycle.WrappedNativeLifecycle
    assert lc.increases_exposure(config.wrap(ALLOCATION, 1)) is True
    assert lc.increases_exposure(config.unwrap(ALLOCATION, 1)) is False
    assert lc.commit_owned(cp.owned, None) == cp.owned
    assert lc.ownership(cp) == {"owned": cp.owned}
    with pytest.raises(DataError, match="observations must cover"):
        wrapped_lifecycle.validate_owned(cp, ())
    with pytest.raises(DataError, match="observations must cover"):
        wrapped_lifecycle.adopt_owned(cp.owned, ())


def test_validate_current_refuses_contract_change_and_unwrap_balance_drop(monkeypatch, wallet_dir):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"])
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = PublicProvider(kind="public_rpc", name="publicnode")
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(
        AVALANCHE,
        wallet,
        provider,
        "https://avalanche-c-chain-rpc.publicnode.com",
        limits,
        public=True,
    )
    target = config.target(ALLOCATION)
    block = Block(
        chain=target.fund.chain,
        number=100,
        hash=block_hash(100, 43114),
        timestamp=int(time.time()),
    )
    before = wrapped_models.Snapshot(
        target=target,
        block=block,
        native_balance=AssetAmount(asset=target.native_asset, amount=5 * 10**18),
        wrapped_balance=AssetAmount(asset=target.wrapped_asset, amount=2 * 10**18),
        contract=target.contract,
        payer=target.fund,
    )
    backend = SimpleNamespace(config=config, retained_fee_exposure=lambda plan: 0)

    # Unwrap balance drop -> precondition_changed
    unwrap_op = wrapped_models.UnwrapOperation(
        account="operator",
        allocation=ALLOCATION,
        target=target,
        amount=AssetAmount(asset=target.wrapped_asset, amount=10**18),
    )
    plan = SimpleNamespace(operation=unwrap_op, before=before, gas=50_000, gas_price=10**9)
    dropped = before.model_copy(
        update={"wrapped_balance": AssetAmount(asset=target.wrapped_asset, amount=10**17)}
    )
    with pytest.raises(DataError, match="wrapped token balance decreased") as exc:
        wrapped_execution.validate_current(backend, plan, dropped)
    assert exc.value.kind == "precondition_changed"

    # Contract code hash change -> deployment_changed
    mutated = before.model_copy(
        update={
            "contract": ContractIdentity(
                address=target.contract.address, code_hash="0x" + "99" * 32
            )
        }
    )
    with pytest.raises(DataError, match="changed after preparation") as exc:
        wrapped_execution.validate_current(backend, plan, mutated)
    assert exc.value.kind == "deployment_changed"


def test_validate_operation_edge_refusals(monkeypatch, wallet_dir):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"])
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = PublicProvider(kind="public_rpc", name="publicnode")
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(
        AVALANCHE,
        wallet,
        provider,
        "https://avalanche-c-chain-rpc.publicnode.com",
        limits,
        public=True,
    )
    target = config.target(ALLOCATION)
    block = Block(
        chain=target.fund.chain,
        number=100,
        hash=block_hash(100, 43114),
        timestamp=int(time.time()),
    )
    before = wrapped_models.Snapshot(
        target=target,
        block=block,
        native_balance=AssetAmount(asset=target.native_asset, amount=5 * 10**18),
        wrapped_balance=AssetAmount(asset=target.wrapped_asset, amount=2 * 10**18),
        contract=target.contract,
        payer=target.fund,
    )
    backend = SimpleNamespace(config=config, guard=lambda: None)
    wrap_intent = config.wrap(ALLOCATION, 100)
    wrap_op = wrapped_execution.plan_operation(config, None, wrap_intent, before)

    closed = SimpleNamespace(mode="closed", decision=SimpleNamespace(intent=wrap_intent))
    with pytest.raises(ValueError, match="closed deployments"):
        wrapped_execution.validate_operation(backend, closed, wrap_op, before)

    no_decision = SimpleNamespace(mode="running", decision=None)
    with pytest.raises(ValueError, match="differs from its retained decision"):
        wrapped_execution.validate_operation(backend, no_decision, wrap_op, before)

    mutated = before.model_copy(
        update={
            "contract": ContractIdentity(
                address=target.contract.address, code_hash="0x" + "88" * 32
            )
        }
    )
    running = SimpleNamespace(mode="running", decision=SimpleNamespace(intent=wrap_intent))
    with pytest.raises(DataError, match="differs from its verified implementation") as exc:
        wrapped_execution.validate_operation(backend, running, wrap_op, mutated)
    assert exc.value.kind == "deployment_changed"


def test_receipt_flows_refuses_wrong_unwrap_event(monkeypatch, wallet_dir):
    wdir, created = wallet_dir
    fake = FakeWrappedChain(AVALANCHE, created["address"])
    install_fake_chain(monkeypatch, AVALANCHE, fake)
    wallet = ax_actions.read_wallet(wdir)
    provider = PublicProvider(kind="public_rpc", name="publicnode")
    limits = ax_actions.FeeLimits(100_000_000_000, 50_000_000_000_000_000)
    config = ax_wrap.deployment(
        AVALANCHE,
        wallet,
        provider,
        "https://avalanche-c-chain-rpc.publicnode.com",
        limits,
        public=True,
    )
    unwrap_op = wrapped_execution.plan_operation(config, None, config.unwrap(ALLOCATION, 500), None)
    wrong_receipt = {"logs": fake._unwrap_logs(499)}
    with pytest.raises(DataError, match="did not emit the requested withdrawal") as exc:
        wrapped_execution.receipt_flows(wrong_receipt, unwrap_op)
    assert exc.value.kind == "receipt"
