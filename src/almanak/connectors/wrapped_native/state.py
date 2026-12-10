"""Durable checkpoint, plan, pending and outcome models for wrapped-native direct actions."""

from datetime import UTC, datetime
from typing import Literal

from pydantic import Field, model_validator

from almanak.connectors.wrapped_native.models import (
    Capabilities,
    Config,
    Intent,
    Operation,
    Ownership,
    Snapshot,
    UnwrapOperation,
    WrapOperation,
)
from almanak.gateway.accounts import ContractCall, HexData, PreparedCall
from almanak.gateway.evm_fees import OpFeeEvidence, validate_fee_evidence
from almanak.gateway.permission_models import PermissionManifest
from almanak.models import AssetAmount, Block, Hash32, Model, UInt
from almanak.operator_deployment import ConsumedNonce, validate_exclusive_origin
from almanak.state import FeeQuote
from almanak.strategy import StrategyDefinition
from almanak.strategy_api import DecisionContext, Memory, OutcomeContext, StrategyDecision
from almanak.transaction_family import TransactionFamily
from almanak.triggers import DecisionSchedule, TriggerEvent
from almanak.work import ChainWork, ObservationScope, validate_work

DecisionInput = DecisionContext[Config, Ownership, Snapshot]
Decision = StrategyDecision[Intent]


class DecisionRecord(Model):
    trigger: TriggerEvent
    identity: str = Field(pattern=r"^[0-9a-f]{32}$")
    intent: Intent
    observations: tuple[Snapshot, ...]
    required_observations: tuple[ObservationScope, ...] = ()
    memory: Memory


class ActionResult(Model):
    intent: Intent
    success: bool
    complete: bool
    moved: AssetAmount
    block: Block
    tx_hash: Hash32

    @property
    def status(self) -> Literal["completed", "intermediate", "failed"]:
        if not self.success:
            return "failed"
        return "completed" if self.complete else "intermediate"

    @property
    def effective_at(self) -> datetime:
        return datetime.fromtimestamp(self.block.timestamp, UTC)


OutcomeInput = OutcomeContext[Config, ActionResult]


class TransactionPlan(Model):
    attempt_id: str
    decision: DecisionRecord
    operation: Operation
    before: Snapshot
    call: ContractCall
    execution: PreparedCall
    nonce: UInt
    gas_estimate: UInt
    gas: UInt
    gas_price: UInt
    fee_quote: FeeQuote | None = None


class Pending(TransactionPlan):
    family: TransactionFamily | None = None
    unsent: bool = False
    raw_transaction: HexData
    tx_hash: Hash32


class Outcome(Model):
    family: TransactionFamily | None = None
    transaction_plan: TransactionPlan | None = None
    revert_reason: str | None = Field(default=None, exclude_if=lambda v: v is None)
    decision: DecisionRecord
    operation: Operation
    tx_hash: Hash32
    nonce: UInt
    before: Snapshot
    after: Snapshot
    success: bool
    wrapped_amount: UInt
    unwrapped_amount: UInt
    gas_paid: AssetAmount
    receipt: dict
    op_fee_evidence: OpFeeEvidence | None = Field(default=None, exclude_if=lambda v: v is None)
    call: ContractCall
    execution: PreparedCall
    accounting_issues: tuple[str, ...] = ()

    @model_validator(mode="after")
    def scope(self):
        validate_fee_evidence(
            self.op_fee_evidence, self.tx_hash, self.after.block, self.receipt, self.gas_paid
        )
        target = self.operation.target
        if any(
            t != target
            for t in (self.before.target, self.after.target, self.decision.intent.target)
        ):
            raise ValueError("outcome must retain its exact wrapped-native target")
        if self.gas_paid.asset != self.before.native_balance.asset:
            raise ValueError("outcome must retain its chain native gas asset")
        if self.success and isinstance(self.operation, WrapOperation):
            if self.wrapped_amount != self.operation.amount.amount or self.unwrapped_amount != 0:
                raise ValueError("successful wrap outcome must record the wrapped amount only")
        elif self.success and isinstance(self.operation, UnwrapOperation):
            if self.unwrapped_amount != self.operation.amount.amount or self.wrapped_amount != 0:
                raise ValueError("successful unwrap outcome must record the unwrapped amount only")
        elif self.wrapped_amount or self.unwrapped_amount:
            raise ValueError("reverted wrap or unwrap outcome cannot record moved amounts")
        return self

    def strategy_result(self) -> ActionResult:
        asset = (
            self.operation.target.wrapped_asset
            if isinstance(self.operation, WrapOperation)
            else self.operation.target.native_asset
        )
        moved = (
            self.wrapped_amount
            if isinstance(self.operation, WrapOperation)
            else (self.unwrapped_amount)
        )
        return ActionResult(
            intent=self.decision.intent,
            success=self.success,
            complete=self.success,
            moved=AssetAmount(asset=asset, amount=moved),
            block=self.after.block,
            tx_hash=self.tx_hash,
        )


Work = ChainWork[DecisionRecord, TransactionPlan, Pending]


class Checkpoint(Model):
    schema_version: Literal[1] = 1
    schedule: DecisionSchedule
    work: tuple[Work, ...] = ()
    scheduler_cursor: UInt = 0
    deployment_id: str
    config: Config
    strategy: StrategyDefinition | None
    capabilities: Capabilities
    permissions: PermissionManifest[Capabilities] | None
    mode: Literal["running", "teardown", "closed"]
    initialized: bool
    memory: Memory = Memory()
    delivered: UInt = 0
    decision: DecisionRecord | None = None
    owned: tuple[Ownership, ...]
    baseline: tuple[Snapshot, ...] = ()
    pending: Pending | None = None
    released: tuple[Pending, ...] = Field(default=(), exclude_if=lambda value: not value)
    plan: TransactionPlan | None = None
    outcomes: tuple[Outcome, ...] = ()
    closure: tuple[Snapshot, ...] = ()
    integrity_error: str | None = None
    operator: bool = Field(default=False, exclude_if=lambda v: not v)
    superseded: tuple[ConsumedNonce, ...] = Field(default=(), exclude_if=lambda v: not v)

    @model_validator(mode="after")
    def scope(self):
        validate_exclusive_origin(self)
        if not self.operator:
            raise ValueError("wrapped-native checkpoints support operator deployments only")
        self.schedule.validate_trigger(self.config.decision_trigger)
        validate_work(self)
        if tuple(o.target for o in self.owned) != tuple(
            self.config.target(a.name) for a in self.config.positions
        ):
            raise ValueError("ownership must identify each configured allocation exactly once")
        if self.delivered > len(self.outcomes):
            raise ValueError("outcome delivery cannot precede retained execution evidence")
        return self
