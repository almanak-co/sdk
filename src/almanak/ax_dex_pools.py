"""DEX pool discovery and on-chain verification for `almanak ax dex-pools`."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cache
from importlib import import_module as import_module
from types import MappingProxyType

from eth_abi import decode
from eth_abi.exceptions import DecodingError
from eth_utils import keccak

from almanak import ax_discovery
from almanak.ax_discovery import (
    FACTORY_CONNECTORS,
    MAX_POOL_PAGES,
    NATIVE_PLACEHOLDERS,
    PAGE_ROWS,
    V4_SPACING,
    PoolCandidate,
    block_report,
    connector_for,
    not_indexed,
    pool_candidate,
    refusal,
    rows,
    source_report,
    vendor_fee,
)
from almanak.caip import AssetType, ChainId
from almanak.connectors.discovery import pool_discovery
from almanak.connectors.uniswap_v4.networks import roles_for
from almanak.connectors.uniswap_v4.pool import key_id
from almanak.connectors.uniswap_v4.resolution import MarketSelection
from almanak.connectors.uniswap_v4.resolution import resolve_market as resolve_market
from almanak.connectors.v3_pool_request import (
    RESOLVED_POOL_CONNECTORS,
    PoolRequest,
    support_level,
)
from almanak.connectors.v3_pool_request import read_pool_state as read_pool_state
from almanak.connectors.v3_pool_request import read_resolved_pool as read_resolved_pool
from almanak.gateway.ethereum import DataError
from almanak.gateway.evm import currency_address, native_asset
from almanak.gateway.evm_logs import topic_address
from almanak.gateway.onchain_lookup import LookupRequest, TokenPools
from almanak.models import ZERO_ADDRESS, Block, address

INCOMPLETE = (
    "the vendor lists a token's busiest pools only; a pool missing here may still exist:"
    " check a known pool with ax pool or ax pool-price"
)
NOT_INDEXED = (
    "the vendor has not indexed this token, so its pools are unknown, not absent:"
    " check a known pool with ax pool or ax pool-price"
)


@dataclass(frozen=True)
class PoolQuery:
    token: AssetType
    quote: AssetType | None
    connector: str | None
    limit: int
    depth_bps: int | None
    offset: int = 0


def dex_pools(lookups, reader, block: Block, query: PoolQuery) -> dict:
    chain = block.chain.chain_id

    @cache
    def connector_of(pool: PoolCandidate) -> str | None:
        return connector_for(pool.vendor_dex) or factory_connector(reader, block, pool)

    matches, limitation = token_pools(lookups, chain, query, connector_of)
    end = query.offset + query.limit
    reports = [
        pool_report(pool, chain, pool_status(reader, block, pool, query, connector_of(pool)))
        for pool in matches[query.offset : end]
    ]
    return {
        "product": "dex_pools",
        "chain": str(chain),
        "token": str(query.token),
        "quote": None if query.quote is None else str(query.quote),
        "block": block_report(block),
        "source": source_report(limitation),
        # `matched` counts the matches in the pages read; `has_more` is whether a later
        # offset returns more of them. An incomplete vendor list may hold others past them.
        "page": {
            "offset": query.offset,
            "limit": query.limit,
            "matched": len(matches),
            "has_more": len(matches) > end,
        },
        "pools": reports,
    }


def pool_report(pool: PoolCandidate, chain: ChainId, status: dict) -> dict:
    """The pool's row; one the chain did not verify also states the vendor's currencies.

    A verified row's `market` names the currencies read on chain. Otherwise only the
    vendor's claim tells a native-coin pool from its wrapped-token twin, so it is
    reported as unverified, the native coin as `slip44` and absent when the vendor omits it.
    """
    if status["status"] == "verified":
        return {**pool.report(), **status}
    claimed = [None if token is None else str(currency(chain, token)) for token in pool.tokens]
    return {**pool.report(), "unverified_vendor_currencies": claimed, **status}


def token_pools(
    lookups, chain: ChainId, query: PoolQuery, connector_of: Callable
) -> tuple[list[PoolCandidate], str | None]:
    """The token's matching pools in the vendor's order, read page by page.

    The vendor's order (24h volume with liquidity) is kept rather than re-ranked,
    so an offset continues the vendor's own list. The vendor offers no snapshot or
    cursor, so its order can shift between calls, and between the pages of one call,
    as volumes move; a pool already read is not repeated. Pages are read until one
    match past the requested window is known, every list read has ended, or the
    page limit is reached. The vendor files native-coin pools under the native
    coin, so a wrapped-native token also reads that list, a page of each in turn
    within the same page limit. A list the vendor has not indexed closes alone; the
    other is still read. The limitation is None only when every list ended within
    the pages read, and names an unindexed token list before a cut one.
    """
    token = currency_address(query.token, chain)
    needed = query.offset + query.limit + 1
    matches: list[PoolCandidate] = []
    seen: set[str] = set()
    # Pages read of each list still open; the least-read list is read next.
    pages = dict.fromkeys(listed_tokens(chain, query), 0)
    limitation = None
    for _ in range(MAX_POOL_PAGES):
        if not pages or len(matches) >= needed:
            break
        listed = min(pages, key=pages.__getitem__)
        pages[listed] += 1
        lookup = TokenPools(chain=chain, token=listed, page=pages[listed])
        result = lookups.fetch(LookupRequest(lookup=lookup)).result
        if not_indexed(result):
            # An unindexed list's pools are unknown, not absent; the other list is still read.
            del pages[listed]
            limitation = NOT_INDEXED if listed == token else limitation or INCOMPLETE
            continue
        page_rows = rows(result)
        for pool in (pool_candidate(row, chain) for row in page_rows):
            if pool is None or pool.pool in seen:
                continue
            seen.add(pool.pool)
            if wanted(pool, chain, query, connector_of, aliased=listed != token):
                matches.append(pool)
        if len(page_rows) < PAGE_ROWS:
            del pages[listed]
    if pages and limitation != NOT_INDEXED:
        return matches, INCOMPLETE
    return matches, limitation


def listed_tokens(chain: ChainId, query: PoolQuery) -> tuple[str, ...]:
    """The vendor lists to read: the token's, and the native coin's for its wrapped token."""
    token = currency_address(query.token, chain)
    if query.connector is not None and not wraps_native(query.connector):
        return (token,)
    if token != wrapped_native(chain):
        return (token,)
    return (token, ZERO_ADDRESS)


def wanted(
    pool: PoolCandidate,
    chain: ChainId,
    query: PoolQuery,
    connector_of: Callable,
    aliased: bool = False,
) -> bool:
    # The vendor's pair is only a filter; the connector's read decides the pair. A pool
    # from the token's own list is kept as before; one from the native coin's list must
    # hold the token as a wrapped native leg.
    assets = held(pool, chain)
    asked = (query.token, query.quote) if aliased else (query.quote,)
    if any(a is not None and currency_address(a, chain) not in assets for a in asked):
        return False
    return query.connector is None or connector_of(pool) == query.connector


def held(pool: PoolCandidate, chain: ChainId) -> set[str]:
    """The vendor's token addresses, with the wrapped token a fund holds for a native leg.

    Only a connector that holds a native leg as its wrapped token (Uniswap V4) adds it;
    the label alone decides, since a V4 pool ID names no contract to ask.
    """
    tokens = {token for token in pool.tokens if token is not None}
    connector = connector_for(pool.vendor_dex)
    if tokens.intersection(NATIVE_PLACEHOLDERS) and wraps_native(connector):
        tokens.add(wrapped_native(chain))
    return tokens


def wraps_native(connector: str | None) -> bool:
    return connector is not None and pool_discovery()[connector].family == "keyed"


def wrapped_native(chain: ChainId) -> str:
    from almanak.connectors.uniswap_v4.custody import custody_asset

    return currency_address(custody_asset(native_asset(chain)), chain)


def pool_status(
    reader, block: Block, pool: PoolCandidate, query: PoolQuery, connector: str | None
) -> dict:
    if connector is None:
        return {
            "connector": None,
            "status": "unsupported",
            "reason": "no SDK connector for this venue: no reviewed factory created it",
        }
    try:
        result = verify(reader, block, pool, connector, query.depth_bps)
    except (DataError, ValueError) as error:
        return {"connector": connector, **refusal(error)}
    missing = result["status"] == "verified" and unmatched(connector, result, query)
    if missing:
        return {
            "connector": connector,
            "status": "refused",
            "reason": f"vendor_mismatch: the pool trades"
            f" {', '.join(sorted(traded(connector, result)))},"
            f" not {missing}",
        }
    return {"connector": connector, **result}


def traded(connector: str, result: dict) -> set[str]:
    """The assets the connector read from the pool, never the vendor's claim."""
    found = pool_discovery()[connector]
    if found.family == "keyed":
        from almanak.connectors.uniswap_v4.custody import custody_asset

        # A native currency trades as the wrapped token the fund holds for it.
        market = (AssetType(result["market"][f"currency{i}"]) for i in (0, 1))
        return {str(a).lower() for c in market for a in {c, custody_asset(c)}}
    return {str(asset).lower() for asset in result["resolution"][found.currencies]}


def unmatched(connector: str, result: dict, query: PoolQuery) -> str | None:
    assets = traded(connector, result)
    for asked in (query.token, query.quote):
        if asked is not None and str(asked).lower() not in assets:
            return str(asked)
    return None


def verify(reader, block: Block, pool: PoolCandidate, connector: str, depth_bps) -> dict:
    if connector == "uniswap_v4":
        return verify_v4(reader, block, pool)
    if connector in RESOLVED_POOL_CONNECTORS:
        return verify_resolved(reader, block, pool, connector)
    return verify_v3(reader, block, pool, connector, depth_bps)


def factory_connector(reader, block: Block, pool: PoolCandidate) -> str | None:
    """The connector whose reviewed factory created the pool, asked of the pool itself.

    A V4 pool ID names no contract, and a pool that does not answer `factory()` is
    left to its label; neither is guessed at.
    """
    if len(pool.pool) != 42:
        return None
    try:
        (factory,) = reader.call(pool.pool, "factory()", block, outputs=("address",))
        return ax_discovery.reviewed_factories(block.chain.chain_id).get(address(factory))
    except (DataError, ValueError):
        return None


@cache
def reviewed_factories(chain: ChainId) -> Mapping[str, str]:
    """Each reviewed factory on the chain and its connector; fixed per chain, so read once."""
    found: dict[str, str] = {}
    for connector in FACTORY_CONNECTORS:
        networks = ax_discovery.import_module(f"almanak.connectors.{connector}.networks")
        try:
            found[networks.deployment_for(chain).factory] = connector
        except DataError:
            continue
    return MappingProxyType(found)


def verify_resolved(reader, block: Block, pool: PoolCandidate, connector: str) -> dict:
    chain = block.chain.chain_id
    state = ax_discovery.read_resolved_pool(
        reader, connector, PoolRequest(chain=chain, pool=pool.pool), block
    )
    result = {
        "status": "verified",
        "support": state["support"],
        "market": {"connector": connector, "chain": str(chain), "pool": pool.pool},
        "resolution": without_selection(state["resolution"]),
        **({"pool_state": state["pool_state"]} if "pool_state" in state else {}),
    }
    if "reason" in state:
        # A verified pool the connector cannot trade: an unfunded Curve pool.
        result.update(status="refused", reason=f"{state['status']}: {state['reason']}")
    return result


def verify_v3(reader, block: Block, pool: PoolCandidate, connector: str, depth_bps) -> dict:
    chain = block.chain.chain_id
    request = PoolRequest(chain=chain, pool=pool.pool)
    state = ax_discovery.read_pool_state(reader, connector, request, block, depth_bps)
    return {
        "status": "verified",
        "support": state["support"],
        "market": {"connector": connector, "chain": str(chain), "pool": pool.pool},
        "resolution": without_selection(state["resolution"]),
        "price": state["price"],
        **({"depth": state["depth"]} if "depth" in state else {}),
    }


def verify_v4(reader, block: Block, pool: PoolCandidate) -> dict:
    """Find the pool's exact key, then let the connector admit and resolve it.

    The hookless key with the standard tick spacing for the vendor's fee is tried
    first, without a read; otherwise the PoolManager's `Initialize` event for the
    pool ID states the key. Either way the key's hash must equal the vendor's pool
    ID. The connector's own resolution then admits or refuses the key, as it does
    for a strategy: a hook needs a reviewed profile, its permission bits, its fee
    mode and code equal to its pin.
    """
    selection = v4_selection(block.chain.chain_id, pool)
    if selection is None or key_id(selection.chain, selection.key) != pool.pool:
        selection = initialized_key(reader, block, pool.pool)
    if selection is None or key_id(selection.chain, selection.key) != pool.pool:
        return {
            "status": "unverified",
            "reason": "the pool's key is not derivable from the vendor or its Initialize event",
        }
    support = support_level("uniswap_v4", block.chain.chain_id)
    resolved = ax_discovery.resolve_market(reader, selection, block)
    return {
        "status": "verified",
        "support": support,
        "market": selection.model_dump(mode="json", exclude_none=True),
        "resolution": without_selection(resolved.summary()),
        **hook_report(resolved.hook),
    }


def hook_report(hook) -> dict:
    """An admitted hook: resolution already refused a key whose code differs from its pin."""
    if hook is None:
        return {}
    return {
        "hook": {
            "profile": hook.profile,
            "address": hook.identity.address,
            "pin": "match",
            "terms": hook.terms.model_dump(mode="json"),
        }
    }


V4_INITIALIZE = (
    "0x"
    + keccak(text="Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)").hex()
)


def initialized_key(reader, block: Block, identifier: str):
    """The key the reviewed PoolManager recorded when it created the pool.

    The pool ID is an indexed topic, so at most one event matches and the whole
    history up to the pinned block is asked for at once. A provider that refuses
    that range, or any answer that is not exactly one canonical event from the
    PoolManager, leaves the key unknown rather than guessed.
    """
    chain = block.chain.chain_id
    manager = roles_for(chain).pool_manager
    query = {
        "address": manager,
        "topics": [V4_INITIALIZE, identifier],
        "fromBlock": "0x0",
        "toBlock": hex(block.number),
    }
    try:
        logs = reader._rpc("eth_getLogs", [query])
        if not isinstance(logs, list) or len(logs) != 1:
            return None
        event = logs[0]
        if event.get("removed") or address(event["address"]) != manager:
            return None
        topics, data = event["topics"], event["data"]
        # Two indexed currencies after the signature and ID, and five ABI words of data.
        if len(topics) != 4 or len(data) != 2 + 5 * 64:
            return None
        if [topic.lower() for topic in topics[:2]] != [V4_INITIALIZE, identifier]:
            return None
        currencies = [topic_address(topic) for topic in topics[2:4]]
        fee, spacing, hooks, _, _ = decode(
            ["uint24", "int24", "address", "uint160", "int24"], bytes.fromhex(data[2:])
        )
        return MarketSelection(
            connector="uniswap_v4",
            chain=chain,
            currency0=currency(chain, currencies[0]),
            currency1=currency(chain, currencies[1]),
            fee=fee,
            tick_spacing=spacing,
            hooks=address(hooks),
        )
    except (DataError, DecodingError, ValueError, KeyError, TypeError, AttributeError):
        return None


def without_selection(summary: dict) -> dict:
    # The resolver echoes the request as `selection`; `market` already states it.
    return {key: value for key, value in summary.items() if key != "selection"}


def v4_selection(chain: ChainId, pool: PoolCandidate):
    fee = pool.fee_pips if pool.fee_pips is not None else vendor_fee(pool.name)
    if fee not in V4_SPACING or None in pool.tokens:
        return None
    currencies = sorted(
        (currency(chain, token) for token in pool.tokens if token is not None),
        key=lambda asset: currency_address(asset, chain),
    )
    if currency_address(currencies[0], chain) == currency_address(currencies[1], chain):
        # A vendor that maps both tokens to one currency states no key; the event can.
        return None
    return MarketSelection(
        connector="uniswap_v4",
        chain=chain,
        currency0=currencies[0],
        currency1=currencies[1],
        fee=fee,
        tick_spacing=V4_SPACING[fee],
    )


def currency(chain: ChainId, token: str) -> AssetType:
    if token in NATIVE_PLACEHOLDERS:
        return native_asset(chain)
    return AssetType(f"{chain}/erc20:{token}")
