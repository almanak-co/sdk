"""Direct action binding for `almanak ax wrap` and `almanak ax unwrap`."""

from almanak.connectors.direct import ALLOCATION, ActionRequest, DirectActions, Wallet


def positions(reader, block, resolved, wallet: Wallet, request: ActionRequest) -> dict:
    """Single wrapped-native allocation for the resolved and verified contract."""
    from almanak.chains import evm_network

    network = evm_network(block.chain.chain_id)
    return {
        "allocations": [
            {
                "name": ALLOCATION,
                "account": wallet.account,
                "chain": block.chain.model_dump(mode="json"),
                "native_asset": str(network.native_asset),
                "wrapped_asset": str(network.wrapped_native),
                "contract": resolved.model_dump(mode="json"),
                "minimum_native_balance": 0,
            }
        ]
    }


def intent(config, observed, request: ActionRequest):
    if request.amount is None:
        raise ValueError(f"{request.action} requires --amount")
    if request.action == "wrap":
        return config.wrap(ALLOCATION, request.amount)
    if request.action == "unwrap":
        return config.unwrap(ALLOCATION, request.amount)
    raise ValueError(f"unsupported wrapped-native action {request.action!r}")


def last_observed(state):
    if state.outcomes:
        return state.outcomes[-1].after
    return state.baseline[0] if state.baseline else None


def position(state) -> dict:
    """The wallet's native and wrapped balances at the last observed block."""
    seen = last_observed(state)
    if seen is None:
        return {"native": None, "wrapped": None}
    return {
        "native": {
            "asset": str(seen.native_balance.asset),
            "amount": str(seen.native_balance.amount),
        },
        "wrapped": {
            "asset": str(seen.wrapped_balance.asset),
            "amount": str(seen.wrapped_balance.amount),
        },
    }


def steps(state) -> list[str]:
    """Wrapping and unwrapping are each one transaction with no approvals."""
    return [state.decision.intent.kind]


DIRECT = DirectActions(
    actions=("wrap", "unwrap"),
    positions=positions,
    intent=intent,
    position=position,
    steps=steps,
)
