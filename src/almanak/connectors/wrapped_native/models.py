"""Typed CAIP-2/CAIP-19 models, intents, operations and capabilities for wrapped native actions."""

from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter, model_validator

from almanak.caip import AssetType
from almanak.capabilities import CapabilityCodec, CapabilitySet
from almanak.chains import evm_network
from almanak.connectors.wrapped_native.pins import pinned_identity
from almanak.gateway.permission_models import ContractIdentity
from almanak.gateway.production_config import ProductionExecution
from almanak.models import (
    Account,
    AssetAmount,
    Block,
    Chain,
    Eoa,
    Model,
    StrategyAccounts,
    UInt,
)
from almanak.triggers import IntervalTrigger


class Target(Model):
    allocation: str = Field(min_length=1)
    account: str = Field(min_length=1)
    fund: Account
    native_asset: AssetType
    wrapped_asset: AssetType
    contract: ContractIdentity

    @model_validator(mode="after")
    def scope(self):
        network = evm_network(self.fund.chain.chain_id)
        if self.native_asset != network.native_asset:
            raise ValueError("wrapped-native target native_asset differs from chain network")
        if self.wrapped_asset != network.wrapped_native:
            raise ValueError("wrapped-native target wrapped_asset differs from chain network")
        expected = pinned_identity(self.fund.chain.chain_id)
        if self.contract != expected or self.contract.address != self.wrapped_asset.reference:
            raise ValueError("wrapped-native target contract differs from its verified pin")
        return self


class Allocation(Model):
    name: str = Field(min_length=1)
    account: str = Field(min_length=1)
    chain: Chain
    native_asset: AssetType
    wrapped_asset: AssetType
    contract: ContractIdentity
    minimum_native_balance: UInt = 0

    @model_validator(mode="after")
    def scope(self):
        if self.chain.environment != "mainnet":
            raise ValueError("wrapped-native direct actions require mainnet chain identity")
        network = evm_network(self.chain.chain_id)
        if self.native_asset != network.native_asset:
            raise ValueError("allocation native_asset differs from chain network")
        if self.wrapped_asset != network.wrapped_native:
            raise ValueError("allocation wrapped_asset differs from chain network")
        if self.contract != pinned_identity(self.chain.chain_id):
            raise ValueError("allocation contract differs from its verified pin")
        return self


class WrapIntent(Model):
    kind: Literal["wrap"] = "wrap"
    target: Target
    amount: AssetAmount

    @model_validator(mode="after")
    def scope(self):
        if self.amount.asset != self.target.native_asset or self.amount.amount <= 0:
            raise ValueError("wrap requires a positive amount of the chain's native asset")
        return self


class UnwrapIntent(Model):
    kind: Literal["unwrap"] = "unwrap"
    target: Target
    amount: AssetAmount

    @model_validator(mode="after")
    def scope(self):
        if self.amount.asset != self.target.wrapped_asset or self.amount.amount <= 0:
            raise ValueError("unwrap requires a positive amount of the chain's wrapped asset")
        return self


Intent = Annotated[WrapIntent | UnwrapIntent, Field(discriminator="kind")]


class WrapOperation(Model):
    kind: Literal["wrap"] = "wrap"
    account: str
    allocation: str
    target: Target
    amount: AssetAmount

    @model_validator(mode="after")
    def scope(self):
        if self.amount.asset != self.target.native_asset or self.amount.amount <= 0:
            raise ValueError("wrap operation requires a positive native amount")
        return self


class UnwrapOperation(Model):
    kind: Literal["unwrap"] = "unwrap"
    account: str
    allocation: str
    target: Target
    amount: AssetAmount

    @model_validator(mode="after")
    def scope(self):
        if self.amount.asset != self.target.wrapped_asset or self.amount.amount <= 0:
            raise ValueError("unwrap operation requires a positive wrapped amount")
        return self


Operation = Annotated[WrapOperation | UnwrapOperation, Field(discriminator="kind")]


class Snapshot(Model):
    target: Target
    block: Block
    native_balance: AssetAmount
    wrapped_balance: AssetAmount
    contract: ContractIdentity
    payer: Account
    simulated: bool = False

    @property
    def allocation(self) -> str:
        return self.target.allocation

    @property
    def effective_at(self) -> datetime:
        return datetime.fromtimestamp(self.block.timestamp, UTC)

    @model_validator(mode="after")
    def scope(self):
        chain = self.block.chain
        if self.target.fund.chain != chain or self.payer != self.target.fund:
            raise ValueError("wrapped-native snapshot differs from its fund account or chain")
        if self.native_balance.asset != self.target.native_asset:
            raise ValueError("wrapped-native snapshot native_balance differs from chain native")
        if self.wrapped_balance.asset != self.target.wrapped_asset:
            raise ValueError("wrapped-native snapshot wrapped_balance differs from wrapped token")
        return self


class Ownership(Model):
    target: Target

    @property
    def empty(self) -> bool:
        return True


class Config(Model):
    connector: Literal["wrapped_native"] = "wrapped_native"
    decision_trigger: IntervalTrigger
    accounts: StrategyAccounts
    allocations: Annotated[tuple[Allocation, ...], Field(min_length=1, max_length=1)]
    production: ProductionExecution

    @model_validator(mode="after")
    def consistent(self):
        (position,) = self.allocations
        binding = self.accounts.binding(position.account)
        if not isinstance(binding.profile, Eoa):
            raise ValueError("wrapped-native direct actions support EOA accounts only")
        if binding.profile.fund.chain != position.chain:
            raise ValueError("wrapped-native allocation chain differs from bound account")
        self.production.validate_accounts(self.accounts, self.allocations)
        return self

    @property
    def positions(self) -> tuple[Allocation, ...]:
        return self.allocations

    def allocation(self, name: str) -> Allocation:
        for item in self.allocations:
            if item.name == name:
                return item
        raise ValueError(f"unknown allocation {name!r}")

    def target(self, name: str) -> Target:
        item = self.allocation(name)
        fund = self.accounts.binding(item.account).profile.fund
        return Target(
            allocation=item.name,
            account=item.account,
            fund=fund,
            native_asset=item.native_asset,
            wrapped_asset=item.wrapped_asset,
            contract=item.contract,
        )

    def wrap(self, allocation: str, amount: int) -> WrapIntent:
        target = self.target(allocation)
        return WrapIntent(
            target=target, amount=AssetAmount(asset=target.native_asset, amount=amount)
        )

    def unwrap(self, allocation: str, amount: int) -> UnwrapIntent:
        target = self.target(allocation)
        return UnwrapIntent(
            target=target, amount=AssetAmount(asset=target.wrapped_asset, amount=amount)
        )


class WrapCapability(Model):
    kind: Literal["wrapped_native"] = "wrapped_native"
    target: Target


Capabilities = CapabilitySet[WrapCapability]


def declared(config: Config) -> Capabilities:
    return Capabilities(
        requirements=tuple(WrapCapability(target=config.target(a.name)) for a in config.allocations)
    )


def validate(config: Config, capabilities: Capabilities) -> None:
    if capabilities != declared(config):
        raise ValueError("wrapped-native capabilities differ from authoritative allocations")


def admit(capabilities: Capabilities, intent) -> None:
    matches = [c for c in capabilities.requirements if c.target == intent.target]
    if len(matches) != 1:
        raise ValueError("wrapped-native intent requires exactly one retained capability")
    if not isinstance(intent, (WrapIntent, UnwrapIntent)):
        raise ValueError("action is outside wrapped-native capability")


def capability_codec() -> CapabilityCodec:
    return CapabilityCodec(
        parameters=TypeAdapter(Config),
        capabilities=TypeAdapter(Capabilities),
        validate=validate,
        admit=admit,
        worker_factory="almanak.connectors.wrapped_native.models:capability_codec",
        declare=declared,
    )
