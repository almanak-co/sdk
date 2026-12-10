"""Direct `almanak ax wrap` and `almanak ax unwrap` commands for native <-> wrapped tokens.

Each command runs one operator action for an EOA wallet through the shared `ax_actions`
record, gateway, signing, reconciliation and `ax recover` machinery, verifying the chain's
pinned canonical wrapped-native contract (WETH, WAVAX, WBNB, WPOL, proxy aeWETH) before
planning or signing.
"""

import json

from almanak import ax_actions
from almanak.caip import ChainId
from almanak.connectors.direct import ActionRequest, Wallet
from almanak.connectors.wrapped_native.direct import positions as wrap_positions
from almanak.connectors.wrapped_native.pins import pinned_identity, verify_wrapped_native

WRAP_ACTIONS = {
    "wrap": (
        "wrap an exact amount of the chain's native asset into its canonical wrapped ERC-20 token"
    ),
    "unwrap": (
        "unwrap an exact amount of the chain's canonical wrapped ERC-20 token into its native asset"
    ),
}


def arguments(commands) -> None:
    """Register `almanak ax wrap` and `almanak ax unwrap`."""
    for name, text in WRAP_ACTIONS.items():
        action = commands.add_parser(name, help=text, description=text)
        action.set_defaults(product="operator-wrap")
        action.add_argument("--chain", required=True, help="strict CAIP-2 chain")
        action.add_argument(
            "--amount",
            type=ax_actions.base_units,
            required=True,
            help="base units (wei) to wrap or unwrap",
        )
        ax_actions.execution_arguments(action)


def validate(parser, args) -> None:
    """Refuse an invalid chain or unlisted public endpoint before opening any transport."""
    from almanak.gateway.providers import public_endpoint

    try:
        chain = ChainId(args.chain)
    except ValueError as error:
        parser.error(f"invalid --chain: {error}")
    if args.public_rpc is not None:
        try:
            public_endpoint(args.public_rpc, chain)
        except ValueError as error:
            parser.error(str(error))


def deployment(chain_id: ChainId, wallet: dict, provider, endpoint: str, limits, *, public=False):
    """Verify the chain's canonical wrapped-native contract and build the operator deployment."""
    from almanak.gateway.ethereum import EXECUTION_RETRY_BUDGET, EthereumReader
    from almanak.models import Chain

    chain = Chain(chain_id=chain_id, environment="mainnet")
    account = Wallet(account=wallet["account"], address=wallet["address"].lower())
    with EthereumReader(chain, endpoint, retry_budget=EXECUTION_RETRY_BUDGET) as reader:
        if public:
            ax_actions.prove_public(reader)
        block = reader.pin_block("latest")
        resolved = verify_wrapped_native(reader, chain_id, block)
    positions = wrap_positions(None, block, resolved, account, ActionRequest("wrap"))
    return ax_actions.configuration("wrapped_native", positions, account, provider, chain, limits)


def command(args) -> int:
    chain = ChainId(args.chain)
    # Refuse chains without a verified wrapped-native pin before reading the wallet or transport.
    pinned_identity(chain)
    action = ActionRequest(action=args.ax_command, amount=args.amount)
    wallet = ax_actions.read_wallet(args.wallet)
    provider, endpoint = ax_actions.transport(args, chain)
    limits = ax_actions.FeeLimits(
        args.max_gas_price_wei, args.max_transaction_fee, args.max_gas_limit
    )
    config = deployment(
        chain, wallet, provider, endpoint, limits, public=args.public_rpc is not None
    )
    backend = ax_actions.production_backend(config, endpoint, wallet if args.execute else None)
    try:
        result = ax_actions.run(config, backend, action, execute=args.execute)
    finally:
        backend.close()
    print(json.dumps(result, indent=2))
    return 0 if not args.execute or result["completed"] else 1
