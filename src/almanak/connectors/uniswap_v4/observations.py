"""Pinned reads and explicit decision quotes for the retained economic inventory."""

from almanak.connectors.dex_residual import entry_or_reason
from almanak.connectors.uniswap_v4 import reader as reads
from almanak.connectors.uniswap_v4.hook_terms import observed_terms
from almanak.connectors.uniswap_v4.math import entry_split
from almanak.connectors.uniswap_v4.pool import read_pool
from almanak.connectors.uniswap_v4.state import Allowance, Ownership, Snapshot
from almanak.connectors.v3_pool_observations import rebalance_amount
from almanak.gateway.ethereum import DataError
from almanak.models import AssetAmount


def initial_owned(config, name):
    allocation, target = config.allocation(name), config.target(name)
    capital, adopt = allocation.capital, allocation.adopt
    counter = 0 if adopt is None else adopt.counter
    inventory0, inventory1 = (
        AssetAmount(asset=held, amount=capital.amount if capital.asset == held else counter)
        for held in target.assets
    )
    return Ownership(
        target=target,
        inventory0=inventory0,
        inventory1=inventory1,
        adopts=None if adopt is None else adopt.nft,
    )


def ownership(config, name, reference):
    if reference is None:
        return initial_owned(config, name)
    if isinstance(reference, Ownership):
        return reference
    return reference.owned


def allowances(reader, target, block):
    result = []
    for asset in target.assets:
        result.append(
            Allowance(
                asset=asset,
                spender=target.contracts.permit2,
                amount=reads.allowance(reader, target, asset, block),
            )
        )
        for spender in (target.contracts.router, target.contracts.position_manager):
            amount, expiration, nonce = reads.permit_allowance(
                reader, target, asset, spender, block
            )
            result.append(
                Allowance(
                    asset=asset,
                    spender=spender,
                    amount=amount,
                    expiration=expiration,
                    nonce=nonce,
                )
            )
    return tuple(result)


def observed_token(owned):
    """The NFT an observation reads, with the range it must have: the owned position, or
    the one the ownership is to adopt, whose range is the target's own."""
    if owned.position is not None:
        return owned.position.token_id, owned.position.range
    if owned.adopts is not None:
        return int(owned.adopts.token_id), None
    return None, None


def position_evidence(reader, owned, block):
    """The NFT's liquidity and fee checkpoints as the chain states them.

    The position read verifies the NFT's owner, pool key and range against the target,
    so an NFT of another wallet, pool or range fails the observation.
    """
    token_id, expected = observed_token(owned)
    if token_id is None:
        return {}
    liquidity, selected = reads.position(reader, owned.target, token_id, block, expected=expected)
    result = {"position_liquidity": liquidity}
    try:
        result["fee_growth"] = reads.fee_growth(reader, owned.target, block, selected)
        _, result["position_growth"] = reads.position_growth(
            reader,
            owned.target,
            token_id,
            block,
            selected,
        )
    except DataError as exc:
        # Ownership and exit authority remain independently verifiable when a fee
        # observation fails. The missing measurement is retained in reports.
        result["fee_error"] = f"fee growth unavailable: {exc.kind}"
    return result


def decision_quotes(reader, config, owned, pool, *, entry=True):
    if config.allocation(owned.target.allocation).adopt is not None:
        # An adopting allocation trades nothing. With no quote in its observations the
        # gateway's swap check has nothing to admit a swap along.
        return {}
    return quotes_for(
        config,
        owned,
        pool,
        lambda amount: reads.quote(reader, owned.target, amount, pool.block),
        entry=entry,
    )


def entry_budget(allocation, owned, funding):
    """One entry slice of capital, capped by the funding inventory the allocation holds.

    Entries repeat: the slice is offered whenever it is above zero, before and after
    other entries and exits. `entry_complete` only records the first exposure. A
    liquidity allocation's entry prepares a mint, which an owned position refuses, so it
    is offered only while no position is held.
    """
    if owned.target.liquidity_enabled and owned.position is not None:
        return 0
    return min(funding.amount, allocation.capital.amount * allocation.entry_swap_bps // 10000)


def entry_amount(owned, pool, funding, budget, quote):
    """The swap part of an entry: all of it for trading, the mint split for liquidity."""
    if not budget or not owned.target.liquidity_enabled:
        return budget
    lower, upper = reads.sqrt_bounds(owned.target, requested=planned_range(owned, pool))
    return entry_split(
        budget,
        pool.sqrt_price_x96,
        lower,
        upper,
        lambda value: quote(AssetAmount(asset=funding.asset, amount=value)).output.amount,
        funding0=funding.asset == owned.target.assets[0],
    )


def quotes_for(config, owned, pool, quote, *, entry=True):
    """Decision quotes; `entry=False` skips the entry quote an exit or teardown cannot use.

    A liquidity entry sizes its swap by a search of Quoter calls, so skipping it also
    skips that search.
    """
    allocation = config.allocation(owned.target.allocation)
    inventory = (owned.inventory0, owned.inventory1)
    funding = next(v for v in inventory if v.asset == allocation.capital.asset)
    counter = next(v for v in inventory if v.asset != allocation.capital.asset)
    result = (
        entry_or_reason(lambda: entry_quote(allocation, owned, pool, funding, quote))
        if entry
        else {}
    )
    if owned.position is None and counter.amount:
        measured = quote(counter)
        result.update(offered("exit_quote", measured) or {"exit_residual": measured})
    if owned.position is None and owned.target.band is not None:
        rebalance = rebalance_amount(owned, pool)
        if rebalance is not None:
            result.update(offered("rebalance_quote", quote(rebalance)))
    return result


def entry_quote(allocation, owned, pool, funding, quote):
    budget = entry_budget(allocation, owned, funding)
    amount = entry_amount(owned, pool, funding, budget, quote)
    if not amount:
        return {}
    return offered("entry_quote", quote(AssetAmount(asset=funding.asset, amount=amount)))


def offered(key, measured):
    """A quote a swap can follow; a zero-output entry or rebalance quote offers none."""
    return {key: measured} if measured.output.amount else {}


def residual_measurement(owned, quote):
    """The exit residual after an exit leg, or nothing when none is measured.

    An unavailable quote leaves the counter obligation visible instead of failing
    the observation that records an already mined leg.
    """
    counter = next(
        v for v in (owned.inventory0, owned.inventory1) if v.asset == owned.target.counter_currency
    )
    if owned.position is not None or not counter.amount:
        return {}
    try:
        measured = quote(counter)
    except DataError:
        return {}
    return {} if measured.output.amount else {"exit_residual": measured}


def planned_range(owned, pool):
    """A banded entry sizes against the position it would open now; fixed ranges need none."""
    if owned.target.band is None:
        return None
    return reads.centered_range(owned.target, pool.tick)


def snapshot(backend, name, block, reference=None, *, quotes=True, residual=False):
    config, reader = backend.config, backend.reader
    target = config.target(name)
    owned = ownership(config, name, reference)
    if isinstance(reference, Snapshot):
        quotes = reference.quotes_included
    if owned.target != target:
        raise ValueError("observation reference belongs to another target")
    profile = config.accounts.binding(target.account).profile
    pool = read_pool(reader, target.pool, block)
    from almanak.configuration.metadata import verify

    verify(config, pool.currency0)
    verify(config, pool.currency1)
    native, wallet0, wallet1, observed_allowances = account_state(
        reader, target, profile.submitter, block
    )
    return Snapshot(
        target=target,
        pool=pool,
        owned=owned,
        wallet0=wallet0,
        wallet1=wallet1,
        allowances=observed_allowances,
        native_balance=AssetAmount(asset=config.allocation(name).native_asset, amount=native),
        payer=profile.submitter,
        quotes_included=quotes,
        **position_evidence(reader, owned, block),
        **observed_terms(reader, target.pool, block, live=True),
        **snapshot_quotes(reader, config, owned, pool, quotes, residual),
    )


def account_state(reader, target, submitter, block):
    """Read payer native balance, fund token balances and ERC-20/Permit2 allowances in one batch."""
    selector = {"blockHash": block.hash, "requireCanonical": True}
    if not (hasattr(reader, "batch_many") and hasattr(reader, "batch_calls")):
        native = int(reader._rpc("eth_getBalance", [submitter.address, selector]), 16)
        wallets = tuple(
            AssetAmount(asset=asset, amount=reads.wallet_balance(reader, target, asset, block))
            for asset in target.assets
        )
        return native, wallets[0], wallets[1], allowances(reader, target, block)
    from almanak.gateway.ethereum import EthCall, decode_calls, encode_calls

    reader._require_pinned(block, f"balanceOf(address) on {target.assets[0].reference}")
    spenders = (target.contracts.router, target.contracts.position_manager)
    abi_calls = [
        *(
            EthCall(asset.reference, "balanceOf(address)", ("address",), (target.fund.address,))
            for asset in target.assets
        ),
        *(
            call
            for asset in target.assets
            for call in (
                EthCall(
                    asset.reference,
                    "allowance(address,address)",
                    ("address", "address"),
                    (target.fund.address, target.contracts.permit2),
                ),
                *(
                    EthCall(
                        target.contracts.permit2,
                        "allowance(address,address,address)",
                        ("address", "address", "address"),
                        (target.fund.address, asset.reference, spender),
                        ("uint160", "uint48", "uint48"),
                    )
                    for spender in spenders
                ),
            )
        ),
    ]
    raw = reader.batch_many(
        [("eth_getBalance", [submitter.address, selector]), *encode_calls(abi_calls, block)]
    )
    decoded = decode_calls(abi_calls, raw[1:])
    wallet0 = AssetAmount(asset=target.assets[0], amount=decoded[0][0])
    wallet1 = AssetAmount(asset=target.assets[1], amount=decoded[1][0])
    observed = []
    offset = 2
    for asset in target.assets:
        observed.append(
            Allowance(asset=asset, spender=target.contracts.permit2, amount=decoded[offset][0])
        )
        offset += 1
        for spender in spenders:
            amount, expiration, nonce = decoded[offset]
            observed.append(
                Allowance(
                    asset=asset,
                    spender=spender,
                    amount=amount,
                    expiration=expiration,
                    nonce=nonce,
                )
            )
            offset += 1
    return int(raw[0], 16), wallet0, wallet1, tuple(observed)


def snapshot_quotes(reader, config, owned, pool, quotes, residual):
    if quotes:
        return decision_quotes(reader, config, owned, pool)
    if residual:
        return residual_measurement(
            owned, lambda amount: reads.quote(reader, owned.target, amount, pool.block)
        )
    return {}
