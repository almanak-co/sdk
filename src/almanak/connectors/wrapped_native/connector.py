"""Internal direct-only connector binding for native <-> wrapped-native actions."""

from pydantic import TypeAdapter

from almanak.connectors.interfaces import Codec, Connector
from almanak.connectors.support import (
    ConnectorChainSupport,
    EconomicAction,
    RunMode,
    op_fee_restrictions,
)
from almanak.connectors.wrapped_native.execution import WrappedNativeExecution
from almanak.connectors.wrapped_native.lifecycle import WrappedNativeLifecycle
from almanak.connectors.wrapped_native.models import (
    Capabilities,
    Config,
    Intent,
    Snapshot,
    capability_codec,
)
from almanak.connectors.wrapped_native.pins import supported_chains
from almanak.connectors.wrapped_native.state import (
    Checkpoint,
    Decision,
    DecisionInput,
    DecisionRecord,
    Outcome,
    OutcomeInput,
    Pending,
    TransactionPlan,
)
from almanak.gateway.permission_models import PermissionManifest


def chain_support() -> tuple[ConnectorChainSupport, ...]:
    actions = (EconomicAction.WRAP, EconomicAction.UNWRAP)
    return tuple(
        ConnectorChainSupport(
            chain=chain,
            modes=(RunMode.PRODUCTION,),
            actions=actions,
            account_profiles=("eoa",),
            restrictions=op_fee_restrictions(chain),
            direct_actions=actions,
        )
        for chain in supported_chains()
    )


class WrappedNativePermissions:
    manifest_type = PermissionManifest[Capabilities]


class WrappedNativeProjection:
    @staticmethod
    def dashboard(state, *, captured_at=None):
        return WrappedNativeProjection.report(state)

    @staticmethod
    def report(state) -> dict:
        return {
            "schema_version": state.schema_version,
            "connector": "wrapped_native",
            "deployment_id": state.deployment_id,
            "mode": state.mode,
            "outcomes": len(state.outcomes),
        }


def connector() -> Connector:
    return Connector(
        chain_support=chain_support(),
        codec=Codec(
            parameters=TypeAdapter(Config),
            parameter_type=Config,
            config=Config,
            checkpoint=Checkpoint,
            snapshot=Snapshot,
            intent=Intent,
            decision=Decision,
            decision_input=DecisionInput,
            outcome_input=OutcomeInput,
            decision_record=DecisionRecord,
            plan=TransactionPlan,
            pending=Pending,
            outcome=Outcome,
            capability=capability_codec(),
            schema_version=1,
            actions=lambda context: context.config,
        ),
        lifecycle=WrappedNativeLifecycle(),
        execution=WrappedNativeExecution(),
        permissions=WrappedNativePermissions(),
        projection=WrappedNativeProjection(),
        fork=None,
    )
