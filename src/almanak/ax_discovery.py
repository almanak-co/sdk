"""Token and pool discovery for `almanak ax resolve` and `ax dex-pools`.

CoinGecko on-chain names the candidates; the chain decides. A token candidate
is verified by reading its `decimals()` and `symbol()` at the pinned block, and
a pool candidate by the connector's own resolver, which refuses a pool from an
unreviewed deployment. Vendor liquidity and volume are reported as the vendor's
figures, absent when the vendor omits them, and never become strategy inputs.
A symbol names candidates only: the author still states the CAIP-19 identity.
"""

import contextvars
import re
import string
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from typing import TYPE_CHECKING

from almanak.ax_portfolio import MAX_IDENTIFIER, NAME_MARKS, display
from almanak.ax_portfolio import name as bounded_name
from almanak.ax_portfolio import symbol as bounded_symbol
from almanak.caip import ChainId
from almanak.connectors.discovery import pool_discovery
from almanak.gateway.ethereum import DataError
from almanak.gateway.onchain_lookup import network
from almanak.models import ZERO_ADDRESS, Block, address

if TYPE_CHECKING:
    from almanak.ax_dex_pools import (
        INCOMPLETE as INCOMPLETE,
    )
    from almanak.ax_dex_pools import (
        NOT_INDEXED as NOT_INDEXED,
    )
    from almanak.ax_dex_pools import (
        V4_INITIALIZE as V4_INITIALIZE,
    )
    from almanak.ax_dex_pools import (
        PoolQuery as PoolQuery,
    )
    from almanak.ax_dex_pools import (
        currency as currency,
    )
    from almanak.ax_dex_pools import (
        dex_pools as dex_pools,
    )
    from almanak.ax_dex_pools import (
        factory_connector as factory_connector,
    )
    from almanak.ax_dex_pools import (
        held as held,
    )
    from almanak.ax_dex_pools import (
        hook_report as hook_report,
    )
    from almanak.ax_dex_pools import (
        import_module as import_module,
    )
    from almanak.ax_dex_pools import (
        initialized_key as initialized_key,
    )
    from almanak.ax_dex_pools import (
        key_id as key_id,
    )
    from almanak.ax_dex_pools import (
        listed_tokens as listed_tokens,
    )
    from almanak.ax_dex_pools import (
        pool_report as pool_report,
    )
    from almanak.ax_dex_pools import (
        pool_status as pool_status,
    )
    from almanak.ax_dex_pools import (
        read_pool_state as read_pool_state,
    )
    from almanak.ax_dex_pools import (
        read_resolved_pool as read_resolved_pool,
    )
    from almanak.ax_dex_pools import (
        resolve_market as resolve_market,
    )
    from almanak.ax_dex_pools import (
        reviewed_factories as reviewed_factories,
    )
    from almanak.ax_dex_pools import (
        token_pools as token_pools,
    )
    from almanak.ax_dex_pools import (
        traded as traded,
    )
    from almanak.ax_dex_pools import (
        unmatched as unmatched,
    )
    from almanak.ax_dex_pools import (
        v4_selection as v4_selection,
    )
    from almanak.ax_dex_pools import (
        verify as verify,
    )
    from almanak.ax_dex_pools import (
        verify_resolved as verify_resolved,
    )
    from almanak.ax_dex_pools import (
        verify_v3 as verify_v3,
    )
    from almanak.ax_dex_pools import (
        verify_v4 as verify_v4,
    )
    from almanak.ax_dex_pools import (
        wanted as wanted,
    )
    from almanak.ax_dex_pools import (
        without_selection as without_selection,
    )
    from almanak.ax_dex_pools import (
        wrapped_native as wrapped_native,
    )
    from almanak.ax_dex_pools import (
        wraps_native as wraps_native,
    )
    from almanak.ax_token_resolve import (
        TRUNCATED as TRUNCATED,
    )
    from almanak.ax_token_resolve import (
        UNLISTED as UNLISTED,
    )
    from almanak.ax_token_resolve import (
        confirmed as confirmed,
    )
    from almanak.ax_token_resolve import (
        onchain_symbol as onchain_symbol,
    )
    from almanak.ax_token_resolve import (
        onchain_token as onchain_token,
    )
    from almanak.ax_token_resolve import (
        recommended as recommended,
    )
    from almanak.ax_token_resolve import (
        resolve as resolve,
    )
    from almanak.ax_token_resolve import (
        searched_tokens as searched_tokens,
    )
    from almanak.ax_token_resolve import (
        symbol_key as symbol_key,
    )
    from almanak.ax_token_resolve import (
        token_details as token_details,
    )
    from almanak.ax_token_resolve import (
        token_report as token_report,
    )
    from almanak.ax_token_resolve import (
        token_rows as token_rows,
    )

# Vendor pages hold 20 rows; a shorter page is the end of the vendor's list.
PAGE_ROWS = 20
# One call reads at most five vendor pages (100 pools, the busiest by the vendor's
# order); a sparse `--quote` filter would otherwise spend ten requests per call.
MAX_POOL_PAGES = 5
SEARCH_PAGES = 2
# One candidate is recommended only when its vendor liquidity is at least this
# multiple of the next one's; otherwise the symbol is reported as ambiguous.
DOMINANCE = 10
# Independent reads, such as each searched token's symbol(), run this many at a time.
READERS = 8

# Each connector declares its vendor labels and whether its pools answer `factory()`
# (`connectors/<id>/discovery.py`); a label only selects which resolver to try.
DEX_CONNECTORS = tuple(
    (label, connector)
    for connector, found in pool_discovery().items()
    for label in found.vendor_labels
)
FACTORY_CONNECTORS = tuple(c for c, found in pool_discovery().items() if found.answers_factory)
# Uniswap V4 tick spacing the factory-era fee tiers use; any other key is not derivable.
V4_SPACING = {100: 1, 500: 10, 3000: 60, 10000: 200}
NATIVE_PLACEHOLDERS = (ZERO_ADDRESS, "0x" + "ee" * 20)
CENT = Decimal("0.01")
MAX_POOL_NAME = 64
POOL_NAME_MARKS = NAME_MARKS + "%"
SLUG = frozenset(string.ascii_letters + string.digits + "._-")


def pool_name(value: object) -> str | None:
    """The vendor's pool label, or absent when it is not a short printable pair label."""
    return display(value, MAX_POOL_NAME, POOL_NAME_MARKS)


def slug(value: object) -> str | None:
    """A bounded ASCII vendor identifier without spaces, slashes or colons."""
    if not isinstance(value, str) or not 0 < len(value) <= MAX_IDENTIFIER:
        return None
    return value if set(value) <= SLUG else None


@dataclass(frozen=True)
class PoolCandidate:
    pool: str
    vendor_dex: str
    name: str | None
    tokens: tuple[str | None, str | None]
    liquidity_usd: str | None
    volume_24h_usd: str | None
    fee_pips: int | None = None

    def report(self) -> dict:
        return {
            "pool": self.pool,
            "name": self.name,
            "vendor_dex": self.vendor_dex,
            "liquidity_usd": self.liquidity_usd,
            "volume_24h_usd": self.volume_24h_usd,
        }


@dataclass(frozen=True)
class TokenCandidate:
    address: str
    symbol: str | None
    name: str | None
    coin_id: str | None
    liquidity_usd: str | None


def connector_for(dex: str) -> str | None:
    for prefix, connector in DEX_CONNECTORS:
        if dex.startswith(prefix):
            return connector
    return None


def usd(value: object) -> str | None:
    """A vendor USD figure as a canonical decimal string; absent stays absent, never zero."""
    if not isinstance(value, str | int | float) or isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
        if not amount.is_finite() or amount < 0:
            return None
        # Vendor reserves carry dozens of digits of float noise; cents are what it measures.
        # A value too large to state in cents is no measurement either; -0 is zero.
        return str(amount.copy_abs().quantize(CENT, rounding=ROUND_DOWN))
    except InvalidOperation:
        return None


def rank(value: str | None) -> Decimal:
    # Unmeasured liquidity sorts last without being read as zero liquidity.
    return Decimal(value) if value is not None else Decimal(-1)


def related(row: dict, name: str) -> str | None:
    links = row.get("relationships")
    entry = links.get(name) if isinstance(links, dict) else None
    link = entry.get("data") if isinstance(entry, dict) else None
    return link.get("id") if isinstance(link, dict) else None


def token_address(identifier: str | None, chain: ChainId) -> str | None:
    """The address in a vendor token ID (`<network>_<address>`) on the requested chain."""
    prefix = network(chain) + "_"
    if not isinstance(identifier, str) or not identifier.startswith(prefix):
        return None
    try:
        return address(identifier.removeprefix(prefix))
    except ValueError:
        return None


def rows(result: object) -> list[dict]:
    data = result.get("data") if isinstance(result, dict) else None
    return [row for row in data if isinstance(row, dict)] if isinstance(data, list) else []


def vendor_fee(name: str | None) -> int | None:
    """The fee in hundredths of a basis point from a vendor pool name such as `WETH / USDC 0.3%`."""
    if name is None:
        return None
    match = re.search(r"(\d+(?:\.\d+)?)%$", name.strip())
    if match is None:
        return None
    pips = Decimal(match.group(1)) * 10_000
    return int(pips) if pips == pips.to_integral_value() else None


def pool_candidate(row: dict, chain: ChainId) -> PoolCandidate | None:
    attributes = row.get("attributes")
    dex = slug(related(row, "dex"))
    if not isinstance(attributes, dict) or dex is None:
        return None
    pool = attributes.get("address")
    if (
        not isinstance(pool, str)
        or re.fullmatch(r"0x([0-9a-fA-F]{40}|[0-9a-fA-F]{64})", pool) is None
    ):
        return None
    volume = attributes.get("volume_usd")
    raw_name = attributes.get("name")
    fee_pips = vendor_fee(raw_name if isinstance(raw_name, str) and len(raw_name) <= 256 else None)
    return PoolCandidate(
        pool=pool.lower(),
        vendor_dex=dex,
        name=pool_name(raw_name),
        tokens=(
            token_address(related(row, "base_token"), chain),
            token_address(related(row, "quote_token"), chain),
        ),
        liquidity_usd=usd(attributes.get("reserve_in_usd")),
        volume_24h_usd=usd(volume.get("h24")) if isinstance(volume, dict) else None,
        fee_pips=fee_pips,
    )


def token_candidate(row: dict) -> TokenCandidate | None:
    attributes = row.get("attributes")
    if not isinstance(attributes, dict):
        return None
    raw_symbol = attributes.get("symbol")
    try:
        token = address(attributes.get("address"))
    except ValueError:
        return None
    if not isinstance(raw_symbol, str):
        return None
    return TokenCandidate(
        address=token,
        symbol=bounded_symbol(raw_symbol),
        name=bounded_name(attributes.get("name")),
        coin_id=slug(attributes.get("coingecko_coin_id")),
        liquidity_usd=usd(attributes.get("total_reserve_in_usd")),
    )


def not_indexed(result: object) -> bool:
    return isinstance(result, dict) and result.get("indexed") is False


def source_report(limitation: str | None) -> dict:
    return {"provider": "coingecko_onchain", "complete": limitation is None} | (
        {} if limitation is None else {"limitation": limitation}
    )


def block_report(block: Block) -> dict:
    return {"number": block.number, "hash": block.hash}


def refusal(error: Exception) -> dict:
    kind = error.kind if isinstance(error, DataError) else "invalid"
    return {"status": "refused", "reason": f"{kind}: {error}"}


def concurrently(read: Callable, items: list) -> list:
    """Each item's read, in item order, with at most READERS in flight.

    Each read runs in its own copy of the caller's context, where the reader's block
    is pinned; the reader's own rate cap admits each call as it is sent. A read that
    raises ends the call, and the reads still queued are not sent.
    """
    pool = ThreadPoolExecutor(READERS)
    try:
        futures = [pool.submit(contextvars.copy_context().run, read, item) for item in items]
        return [future.result() for future in futures]
    finally:
        pool.shutdown(cancel_futures=True)


_TOKEN_RESOLVE_EXPORTS = frozenset(
    {
        "TRUNCATED",
        "UNLISTED",
        "confirmed",
        "onchain_symbol",
        "onchain_token",
        "recommended",
        "resolve",
        "searched_tokens",
        "symbol_key",
        "token_details",
        "token_report",
        "token_rows",
    }
)

_DEX_POOLS_EXPORTS = frozenset(
    {
        "INCOMPLETE",
        "NOT_INDEXED",
        "V4_INITIALIZE",
        "PoolQuery",
        "currency",
        "dex_pools",
        "factory_connector",
        "held",
        "hook_report",
        "import_module",
        "initialized_key",
        "key_id",
        "listed_tokens",
        "pool_report",
        "pool_status",
        "read_pool_state",
        "read_resolved_pool",
        "resolve_market",
        "reviewed_factories",
        "token_pools",
        "traded",
        "unmatched",
        "v4_selection",
        "verify",
        "verify_resolved",
        "verify_v3",
        "verify_v4",
        "wanted",
        "without_selection",
        "wrapped_native",
        "wraps_native",
    }
)


def __getattr__(name: str):
    if name in _TOKEN_RESOLVE_EXPORTS:
        from almanak import ax_token_resolve

        return getattr(ax_token_resolve, name)
    if name in _DEX_POOLS_EXPORTS:
        from almanak import ax_dex_pools

        return getattr(ax_dex_pools, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
