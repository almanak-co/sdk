"""Token candidate discovery and on-chain verification for `almanak ax resolve`."""

import re
import unicodedata
from collections.abc import Callable
from decimal import Decimal
from functools import cache

from almanak.ax_discovery import (
    DOMINANCE,
    PAGE_ROWS,
    SEARCH_PAGES,
    TokenCandidate,
    block_report,
    concurrently,
    not_indexed,
    rank,
    refusal,
    related,
    rows,
    source_report,
    token_address,
    token_candidate,
)
from almanak.ax_portfolio import symbol as bounded_symbol
from almanak.caip import AssetType, ChainId
from almanak.gateway.ethereum import DataError
from almanak.gateway.onchain_lookup import MAX_TOKENS, LookupRequest, PoolSearch, Tokens
from almanak.models import Block, address

UNLISTED = (
    "the vendor has not indexed every token looked up, so a candidate or its vendor"
    " figures may be missing: check a known token by its address"
)
TRUNCATED = (
    f"the vendor's search was read for its first {SEARCH_PAGES * PAGE_ROWS} pools only;"
    " a candidate missing here may still exist: check a known token by its address"
)


def resolve(lookups, reader, block: Block, query: str, limit: int) -> dict:
    chain = block.chain.chain_id

    @cache
    def own_symbol(token: TokenCandidate) -> str | None:
        return onchain_symbol(reader, block, token)

    tokens, limitation = token_rows(lookups, chain, query, own_symbol)
    # The recommendation compares the leader with the next match, even past the limit.
    candidates = concurrently(
        lambda token: token_report(reader, block, token, own_symbol), tokens[: max(limit, 2)]
    )
    return {
        "product": "token_candidates",
        "chain": str(chain),
        "query": query,
        "block": block_report(block),
        "source": source_report(limitation),
        "candidates": candidates[:limit],
        # Liquidity is each token's total over all its pools, and a token large enough
        # to rival the leader has pools in the first pages read; a cut search can still
        # miss a smaller one, which `source.limitation` reports. An unindexed lookup
        # names no leader.
        "recommended": None if limitation == UNLISTED else recommended(candidates),
    }


def token_rows(
    lookups, chain: ChainId, query: str, read_symbol: Callable
) -> tuple[list[TokenCandidate], str | None]:
    if re.fullmatch(r"0x[0-9a-fA-F]{40}", query):
        token = address(query)
        found, indexed = token_details(lookups, chain, (token,))
        # A token the vendor does not list is still read on chain, without vendor figures.
        unlisted = TokenCandidate(token, symbol=None, name=None, coin_id=None, liquidity_usd=None)
        return found or [unlisted], None if indexed else UNLISTED
    searched, limitation = searched_tokens(lookups, chain, query)
    found, indexed = token_details(lookups, chain, searched)
    wanted = symbol_key(query)
    # The vendor can list a token under another symbol (USD₮0 as USDT), so a token
    # matches by its vendor symbol or by its own symbol().
    listed = [token for token in found if symbol_key(token.symbol or "") == wanted]
    others = [token for token in found if token not in listed]
    own = concurrently(read_symbol, others)
    matching = listed + [
        token
        for token, symbol in zip(others, own, strict=True)
        if symbol_key(symbol or "") == wanted
    ]
    ranked = sorted(matching, key=lambda token: rank(token.liquidity_usd), reverse=True)
    # An unindexed batch outranks a cut search: only it withholds the recommendation.
    return ranked, limitation if indexed else UNLISTED


def symbol_key(symbol: str) -> str:
    return unicodedata.normalize("NFKC", symbol).casefold()


def onchain_symbol(reader, block: Block, token: TokenCandidate) -> str | None:
    try:
        (raw,) = reader.call(token.address, "symbol()", block, outputs=("string",))
    except DataError:
        return None
    return bounded_symbol(raw)


def searched_tokens(lookups, chain: ChainId, query: str) -> tuple[tuple[str, ...], str | None]:
    """Every token in the pools the vendor's search returns, in its order.

    The limitation is None only when the search ended within the pages read.
    """
    seen: dict[str, None] = {}
    for page in range(1, SEARCH_PAGES + 1):
        result = lookups.fetch(
            LookupRequest(lookup=PoolSearch(chain=chain, query=query, page=page))
        ).result
        if not_indexed(result):
            return tuple(seen), UNLISTED
        found = rows(result)
        for row in found:
            for name in ("base_token", "quote_token"):
                token = token_address(related(row, name), chain)
                if token is not None:
                    seen.setdefault(token, None)
        if len(found) < PAGE_ROWS:
            return tuple(seen), None
    return tuple(seen), TRUNCATED


def token_details(
    lookups, chain: ChainId, tokens: tuple[str, ...]
) -> tuple[list[TokenCandidate], bool]:
    """Details for every token, fetched in the vendor's batches so none is dropped.

    The flag is False when the vendor has not indexed a batch.
    """
    found: list[TokenCandidate] = []
    indexed = True
    for start in range(0, len(tokens), MAX_TOKENS):
        batch = Tokens(chain=chain, tokens=tokens[start : start + MAX_TOKENS])
        result = lookups.fetch(LookupRequest(lookup=batch)).result
        indexed = indexed and not not_indexed(result)
        parsed = (token_candidate(row) for row in rows(result))
        found.extend(token for token in parsed if token is not None)
    return found, indexed


def token_report(reader, block: Block, token: TokenCandidate, own_symbol: Callable) -> dict:
    asset = AssetType(f"{block.chain.chain_id}/erc20:{token.address}")
    report = {
        "asset": str(asset),
        "symbol": token.symbol,
        "name": token.name,
        "coingecko_coin_id": token.coin_id,
        "liquidity_usd": token.liquidity_usd,
    }
    return {**report, **onchain_token(reader, block, token, own_symbol)}


def onchain_token(reader, block: Block, token: TokenCandidate, own_symbol: Callable) -> dict:
    try:
        (decimals,) = reader.call(token.address, "decimals()", block, outputs=("uint8",))
    except DataError as error:
        return refusal(error)
    # Some tokens return symbol() as bytes32; the decimals read alone verifies the contract.
    return {
        "status": "verified",
        "decimals": decimals,
        "onchain_symbol": own_symbol(token),
    }


def recommended(candidates: list[dict]) -> str | None:
    """The leading candidate, only when the chain confirms it and it clearly leads.

    It must be verified and answer `symbol()` with the symbol the vendor lists. With
    several candidates both leading liquidity figures must be measured, the first
    above zero and at least `DOMINANCE` times the second; an unmeasured runner-up
    cannot be shown to trail, and two figures below a cent show no lead.
    """
    if not candidates or not confirmed(candidates[0]):
        return None
    if len(candidates) == 1:
        return candidates[0]["asset"]
    first, second = candidates[0]["liquidity_usd"], candidates[1]["liquidity_usd"]
    if first is None or second is None or Decimal(first) <= 0:
        return None
    if Decimal(first) < DOMINANCE * Decimal(second):
        return None
    return candidates[0]["asset"]


def confirmed(candidate: dict) -> bool:
    symbol, listed = candidate.get("onchain_symbol"), candidate["symbol"]
    return (
        candidate["status"] == "verified"
        and isinstance(symbol, str)
        and isinstance(listed, str)
        and symbol_key(symbol) == symbol_key(listed)
    )
