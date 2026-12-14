"""Lifecycle state transitions for wrapped-native direct operator deployments."""

from uuid import uuid4

from almanak.connectors.wrapped_native.models import Ownership, WrapIntent
from almanak.gateway.ethereum import DataError
from almanak.triggers import DecisionSchedule
from almanak.work import initial_work


def validate_owned(state, observations) -> None:
    if tuple(o.target for o in observations) != tuple(o.target for o in state.owned):
        raise DataError(
            "ownership_mismatch",
            "observations must cover the configured wrapped-native allocation",
        )


def adopt_owned(owned, observed):
    if tuple(o.target for o in observed) != tuple(o.target for o in owned):
        raise DataError(
            "ownership_mismatch",
            "observations must cover the configured wrapped-native allocation",
        )
    return owned


class WrappedNativeLifecycle:
    validate_initial = staticmethod(validate_owned)
    validate_owned = staticmethod(validate_owned)
    adopt = staticmethod(adopt_owned)
    validate_closure = staticmethod(validate_owned)

    @staticmethod
    def commit_owned(retained, outcome):
        return retained

    @staticmethod
    def ownership(state, outcome=None) -> dict:
        return {"owned": state.owned}

    @staticmethod
    def increases_exposure(intent) -> bool:
        return isinstance(intent, WrapIntent)

    @staticmethod
    def initial(config, strategy, capabilities, permissions):
        from almanak.connectors.wrapped_native.state import Checkpoint, Work

        return Checkpoint(
            schedule=DecisionSchedule(),
            work=initial_work(config, Work),
            deployment_id=uuid4().hex,
            config=config,
            strategy=strategy,
            capabilities=capabilities,
            permissions=permissions,
            mode="running",
            initialized=False,
            operator=strategy is None,
            owned=tuple(Ownership(target=config.target(a.name)) for a in config.positions),
        )
