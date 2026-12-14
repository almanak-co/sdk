"""Pinned canonical wrapped-native contract identities and on-chain verification.

Each chain's wrapped-native contract (WETH, WAVAX, WBNB, WPOL, proxy aeWETH) is pinned by
exact address, runtime code hash and, for upgradeable proxies (Arbitrum, Robinhood), EIP-1967
implementation address and code hash. The single authoritative pin table lives in
`uniswap_v4/artifacts/native-routes.json`, cross-checked against `almanak.chains.evm_network`.
"""

from functools import cache

from almanak.caip import ChainId
from almanak.chains import evm_network
from almanak.connectors.uniswap_v4.native_router import routes
from almanak.gateway.ethereum import DataError
from almanak.gateway.permission_models import ContractIdentity
from almanak.gateway.roles_storage import AuthorityReader
from almanak.models import Block


@cache
def supported_chains() -> tuple[ChainId, ...]:
    """Chains with a verified wrapped-native contract pin."""
    return tuple(ChainId(chain) for chain in routes())


@cache
def pinned_identity(chain: ChainId) -> ContractIdentity:
    """Verified canonical wrapped-native contract identity for `chain`."""
    entry = routes().get(str(chain))
    if entry is None:
        supported = ", ".join(map(str, supported_chains()))
        raise ValueError(
            f"no verified wrapped-native contract pin for {chain}; supported chains: {supported}"
        )
    identity = ContractIdentity.model_validate(entry["wrapped_native"])
    expected = evm_network(chain).wrapped_native.reference
    if identity.address != expected:
        raise ValueError(
            f"pinned wrapped-native address {identity.address} differs from network {expected}"
        )
    return identity


def verify_wrapped_native(reader, chain: ChainId, block: Block) -> ContractIdentity:
    """Read and verify the canonical wrapped-native contract at `block`."""
    expected = pinned_identity(chain)
    try:
        observed = AuthorityReader(reader, block).identity(expected.address)
    except DataError as exc:
        if exc.kind == "authority":
            raise DataError(
                "deployment_changed",
                f"wrapped native contract {expected.address} on {chain} failed verification: {exc}",
            ) from exc
        raise
    if observed != expected:
        raise DataError(
            "deployment_changed",
            f"wrapped native contract {expected.address} on {chain} differs from its verified"
            " implementation",
        )
    return observed
