"""`almanak ax` liquidity commands for Uniswap V4: one position in one pool named by its key.

Component evidence without signing or chain access: the pool is resolved from its
retained resolution reads, and observations are built over it. The fork rehearsal of
the whole commands is tests/fork/test_ax_liquidity_uniswap_v4.py.
"""

import json
from math import isqrt
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from almanak import ax, ax_actions
from almanak.caip import AssetId, AssetType, ChainId
from almanak.chains import evm_network
from almanak.cli_arguments import build_parser, parse_validated
from almanak.configuration.composed import Parameters as ComposedParameters
from almanak.connectors import direct
from almanak.connectors.composition import connector_from_wire
from almanak.connectors.direct import ALLOCATION, ActionRequest, AlreadyComplete, NftNotHeld
from almanak.connectors.support import RunMode, uniswap_candidate_entry, uniswap_support
from almanak.connectors.uniswap_v4 import (
    abi,
    liquidity_direct,
    observations,
    position_request,
    reconciliation,
)
from almanak.connectors.uniswap_v4 import reader as reads
from almanak.connectors.uniswap_v4.domain import PoolObservation
from almanak.connectors.uniswap_v4.math import amounts as principal_of
from almanak.connectors.uniswap_v4.math import liquidity_for, sqrt_at_tick
from almanak.connectors.uniswap_v4.models import Allocation, Target
from almanak.connectors.uniswap_v4.position_request import PositionRequest
from almanak.connectors.uniswap_v4.state import Burn, Collect, Mint, Snapshot
from almanak.dex_intents import RevokeExchange, SwapExactInput
from almanak.gateway.ethereum import DataError, Reverted
from almanak.models import AssetAmount
from almanak.operator_deployment import refuse_adoption
from almanak.strategy import StrategyDefinition
from tests import test_ax_swap as family
from tests import test_ax_swap_uniswap_v4 as swaps
from tests.read_at_support import read_at

CONNECTOR = "uniswap_v4"
USDC, WETH, NATIVE = swaps.USDC, swaps.WETH, swaps.NATIVE
WALLET = swaps.WALLET
KINDS = (
    "swap_exact_input",
    "open_liquidity",
    "collect_liquidity_fees",
    "close_liquidity",
    "revoke_exchange",
)
COMMANDS = ("open-liquidity", "collect-liquidity-fees", "close-liquidity", "revoke-exchange")
# The range the tests open: around the observed tick 0, aligned to the pool's spacing 10.
LOWER, UPPER = -600, 600
AMOUNT0, AMOUNT1 = 5000, 7000
TOKEN = 4242
UNLIMITED_TOKEN, UNLIMITED_PERMIT, FAR = 2**256 - 1, 2**160 - 1, 2**48 - 1
GROWTH = (11, 13)


def stated(action, **changes):
    values = {"slippage_bps": 50, "deadline_seconds": 300}
    if action == "open-liquidity":
        values.update(tick_lower=LOWER, tick_upper=UPPER, amount0=AMOUNT0, amount1=AMOUNT1)
    if action in ("collect-liquidity-fees", "revoke-exchange"):
        values = {}
    if action in liquidity_direct.NFT_ACTIONS:
        values["token_id"] = TOKEN
    return ActionRequest(action, **{**values, **changes})


def nft(market, token=TOKEN):
    manager = market.contracts.position_manager
    return AssetId(f"{market.pool.chain.chain_id}/erc721:{manager}/{token}")


def packed(lower, upper):
    """A PositionInfo word holding the two ticks as the PositionManager packs them."""
    return ((upper & 0xFFFFFF) << 32) | ((lower & 0xFFFFFF) << 8)


class Manager:
    """A reader that answers the PositionManager's reads of one NFT."""

    def __init__(self, market, *, owner=WALLET.address, key=None, liquidity=900, ticks=None):
        self.owner, self.liquidity = owner, liquidity
        self.key = abi.pool_key(market.pool) if key is None else key
        self.ticks = ticks or (LOWER, UPPER)

    def call(self, target, signature, block, *, inputs=(), args=(), outputs=()):
        if signature == "ownerOf(uint256)":
            if self.owner is None:
                raise Reverted("revert", "NOT_MINTED")
            return (self.owner,)
        if signature == "getPoolAndPositionInfo(uint256)":
            return self.key, packed(*self.ticks)
        return (self.liquidity,)


def positions(market, action, reader=None, **changes):
    request = stated(action, **changes)
    reader = reader or Manager(market)
    return direct.binding(CONNECTOR).positions(reader, market.block, market, WALLET, request)


def config_for(market, action, reader=None, **changes):
    return swaps.configuration(positions(market, action, reader, **changes), market)


def allowances(target, tokens=(0, 0), permits=((0, 0), (0, 0)), routed=((0, 0), (0, 0))):
    """Every allowance an observation reads; `tokens` are the ERC-20 approvals to Permit2,
    `permits` the amount and expiration of each Permit2 allowance to the manager and
    `routed` those of each Permit2 allowance to the router."""
    contracts, rows = target.contracts, []
    for asset, token, permit, route in zip(target.assets, tokens, permits, routed, strict=True):
        rows.append({"asset": asset, "spender": contracts.permit2, "amount": token})
        for spender in (contracts.router, contracts.position_manager):
            amount, expiration = permit if spender == contracts.position_manager else route
            row = {"asset": asset, "spender": spender, "amount": amount}
            rows.append({**row, "expiration": expiration, "nonce": 0})
    return tuple(rows)


def observed(config, owned, market, *, wallets=(9000, 9000), **stated_fields):
    """An on-chain observation of the deployment's one position at the resolved block."""
    target = config.target(ALLOCATION)
    pool = PoolObservation(
        source=market.pool,
        block=market.block,
        currency0=market.asset0,
        currency1=market.asset1,
        sqrt_price_x96=stated_fields.pop("sqrt_price", 2**96),
        tick=0,
        liquidity=10**18,
        protocol_fee=0,
        lp_fee=market.pool.fee,
    )
    granted = allowances(
        target,
        stated_fields.pop("tokens", (0, 0)),
        stated_fields.pop("permits", ((0, 0), (0, 0))),
        stated_fields.pop("routed", ((0, 0), (0, 0))),
    )
    native = AssetAmount(asset=evm_network(market.pool.chain.chain_id).native_asset, amount=10**18)
    return Snapshot(
        target=target,
        pool=pool,
        owned=owned,
        wallet0=AssetAmount(asset=target.assets[0], amount=wallets[0]),
        wallet1=AssetAmount(asset=target.assets[1], amount=wallets[1]),
        allowances=granted,
        native_balance=native,
        payer=target.fund,
        **stated_fields,
    )


def opening():
    """An open deployment with the observation its request is admitted with."""
    market = swaps.resolved()
    config = config_for(market, "open-liquidity")
    state = swaps.created(config)
    return market, config, state, observed(config, state.owned[0], market)


def adopting(action="collect-liquidity-fees", *, liquidity=900, growth=GROWTH):
    """A deployment that has adopted the named NFT, with its admitting observation."""
    market = swaps.resolved()
    config = config_for(market, action)
    state = swaps.created(config)
    found = connector_from_wire({"connector": CONNECTOR})
    before = observed(
        config, state.owned[0], market, position_liquidity=liquidity, position_growth=growth
    )
    owned = found.lifecycle.adopt(state.owned, (before,))
    state = state.model_copy(update={"owned": owned, "initialized": True, "baseline": (before,)})
    seen = observed(
        config,
        owned[0],
        market,
        position_liquidity=liquidity,
        position_growth=growth,
        fee_growth=growth,
    )
    return market, config, state, seen


def validating(config, state, intent, seen, *, operator=True):
    """The connector's own validation of one operation under one retained decision, of an
    operator deployment or, with `operator=False`, of a strategy's."""
    execution = connector_from_wire({"connector": CONNECTOR}).execution
    deciding = SimpleNamespace(
        config=config,
        owned=state.owned,
        capabilities=state.capabilities,
        decision=SimpleNamespace(intent=intent, observations=(seen,)),
        outcomes=(),
        mode="running",
        operator=operator,
    )

    def step(before, operation=None):
        planned = operation or execution.operation(
            config, deciding, deciding.decision.intent, before
        )
        execution.validate_operation(None, deciding, planned, before)
        return planned

    return deciding, step


def test_the_connector_serves_open_collect_close_and_revoke_and_no_partial_change():
    found = connector_from_wire({"connector": CONNECTOR})
    assert direct.binding(CONNECTOR).actions == ("swap", *COMMANDS)
    production = [cell for cell in found.chain_support if RunMode.PRODUCTION in cell.modes]
    assert len(production) == 8
    for cell in production:
        assert tuple(str(action) for action in cell.direct_actions) == KINDS
        for command in COMMANDS:
            direct.require_direct(CONNECTOR, cell.chain, ActionRequest(command))
    for unserved in ("increase-liquidity", "decrease-liquidity"):
        assert CONNECTOR not in direct.connectors_for(unserved)
        with pytest.raises(ValueError, match=f"uniswap_v4 serves no direct {unserved}"):
            direct.require_direct(CONNECTOR, production[0].chain, ActionRequest(unserved))
    template = next(cell for cell in uniswap_support() if cell.direct_actions)
    start = template.historical[0].backtest_start_at
    assert uniswap_candidate_entry(template, "eip155:59144", start).direct_actions == ()


def test_an_open_states_a_range_and_two_amounts_as_the_whole_inventory():
    market = swaps.resolved()
    config = config_for(market, "open-liquidity")
    (allocation,) = config.allocations
    assert (allocation.range.lower, allocation.range.upper) == (LOWER, UPPER)
    assert (str(allocation.capital.asset), allocation.capital.amount) == (USDC, AMOUNT0)
    assert (allocation.adopt.counter, allocation.adopt.nft) == (AMOUNT1, None)
    # Nothing is swapped: the entry share is stated as zero and there is no band.
    assert (allocation.entry_swap_bps, allocation.band) == (0, None)
    assert (allocation.slippage_bps, allocation.deadline_seconds) == (50, 300)
    owned = swaps.created(config).owned[0]
    assert (owned.inventory0.amount, owned.inventory1.amount) == (AMOUNT0, AMOUNT1)
    assert (owned.position, owned.adopts, config.target(ALLOCATION).liquidity_enabled) == (
        None,
        None,
        True,
    )


def test_an_open_refuses_what_it_cannot_mint_into_or_from():
    market = swaps.resolved()
    with pytest.raises(ValueError, match="multiples of the pool's tick spacing, 10"):
        positions(market, "open-liquidity", tick_lower=-605)
    with pytest.raises(ValueError, match="--tick-lower must be below --tick-upper"):
        positions(market, "open-liquidity", tick_lower=UPPER, tick_upper=LOWER)
    with pytest.raises(ValueError, match="requires --amount0 or --amount1 above zero"):
        positions(market, "open-liquidity", amount0=0, amount1=0)
    with pytest.raises(ValueError, match="open-liquidity requires --slippage-bps"):
        positions(market, "open-liquidity", slippage_bps=None)
    with pytest.raises(ValueError, match="close-liquidity requires --slippage-bps"):
        positions(market, "close-liquidity", slippage_bps=None)
    with pytest.raises(ValueError, match="collect-liquidity-fees requires --token-id"):
        positions(market, "collect-liquidity-fees", token_id=None)


@pytest.mark.parametrize("action", ["collect-liquidity-fees", "close-liquidity"])
def test_a_named_nft_is_read_and_becomes_the_allocations_range_and_adoption(action):
    market = swaps.resolved()
    config = config_for(market, action, Manager(market, ticks=(-120, 240)))
    (allocation,) = config.allocations
    assert (allocation.range.lower, allocation.range.upper) == (-120, 240)
    assert (allocation.capital.amount, allocation.adopt.counter) == (0, 0)
    assert allocation.adopt.nft == nft(market) and allocation.entry_swap_bps == 0
    owned = swaps.created(config).owned[0]
    assert (owned.adopts, owned.position) == (nft(market), None)
    assert (owned.inventory0.amount, owned.inventory1.amount) == (0, 0)


@pytest.mark.parametrize("action", ["collect-liquidity-fees", "close-liquidity"])
def test_a_wrong_token_id_is_refused_by_name(action):
    market = swaps.resolved()
    other = "0x" + "77" * 20
    with pytest.raises(ValueError, match=f"NFT {TOKEN} belongs to {other}, not to the wallet"):
        positions(market, action, Manager(market, owner=other))
    foreign = (*abi.pool_key(market.pool)[:2], 3000, 60, abi.pool_key(market.pool)[4])
    with pytest.raises(ValueError, match=f"NFT {TOKEN} is a position of another pool key"):
        positions(market, action, Manager(market, key=foreign))
    with pytest.raises(ValueError, match=f"NFT {TOKEN} holds no liquidity"):
        positions(market, action, Manager(market, liquidity=0))
    with pytest.raises(ValueError, match=f"holds no NFT {TOKEN}"):
        positions(market, action, Manager(market, owner=None))
    # A direct action pins the head: its refusal names the block and hints at no selector.
    with pytest.raises(NftNotHeld, match=f"holds no NFT {TOKEN} at block {market.block.number}$"):
        positions(market, action, Manager(market, owner=None))


def test_an_adopting_allocation_trades_nothing_and_only_an_operator_states_one():
    market = swaps.resolved()
    wire = config_for(market, "open-liquidity").allocations[0].model_dump(mode="json")

    def allocation(**changes):
        return Allocation.model_validate_json(json.dumps({**wire, **changes}))

    assert allocation().adopt.counter == AMOUNT1
    # The default entry share offers the whole capital as a swap, so it must be zero.
    for refused in ({"entry_swap_bps": 10000}, {"band": {"width": 100}}):
        with pytest.raises(ValidationError, match="states no entry swap and no band"):
            allocation(**refused)
    # Without a range there is nothing to mint into and no NFT to take over.
    empty, bare = {"asset": USDC, "amount": 0}, {"counter": 0}
    for held in (
        {},
        {"capital": empty},
        {"capital": empty, "adopt": {"counter": 1}},
        {"capital": empty, "adopt": {"counter": 0, "nft": str(nft(market))}},
    ):
        with pytest.raises(ValidationError, match="without a fixed range holds nothing"):
            allocation(range=None, **held)
    assert allocation(range=None, capital=empty, adopt=bare).liquidity_enabled is False
    elsewhere = f"eip155:1/erc721:0x{'55' * 20}/7"
    with pytest.raises(ValidationError, match="one of the allocation's PositionManager"):
        allocation(adopt={"counter": 0, "nft": elsewhere})
    # Only an adopting allocation may state no capital.
    assert allocation(capital=empty).capital.amount == 0
    with pytest.raises(ValidationError, match="capital must fit positive uint128"):
        allocation(capital=empty, adopt=None, entry_swap_bps=0)
    # A strategy allocation keeps its wire form, and a strategy deployment refuses one.
    plain = swaps.strategy_checkpoint()
    assert "adopt" not in plain.config.allocations[0].model_dump()
    assert "adopts" not in plain.owned[0].model_dump()


def test_only_an_operator_deployment_carries_an_adoption_on_any_path():
    market = swaps.resolved()
    config = config_for(market, "open-liquidity")
    strategy = StrategyDefinition(filename="strategy.py", source="def decide(context):\n    pass\n")
    refusal = "only an operator deployment adopts inventory or a position"
    # A strategy checkpoint, created or decoded: the shared origin check refuses both.
    with pytest.raises(ValueError, match=refusal):
        swaps.created(config, strategy)
    operator = swaps.created(config)
    wire = {**json.loads(operator.model_dump_json()), "operator": False}
    wire["strategy"] = strategy.model_dump()
    with pytest.raises(ValueError, match=refusal):
        type(operator).model_validate_json(json.dumps(wire))
    # A composed configuration, which is a strategy's or a backtest's.
    (allocation,) = config.allocations
    composed = SimpleNamespace(
        allocations=(allocation,),
        accounts=SimpleNamespace(bindings=(SimpleNamespace(name=allocation.account),)),
    )
    with pytest.raises(ValueError, match=refusal):
        ComposedParameters.scope(composed)
    # The shared refusal is the one the connector's own allocation meets.
    with pytest.raises(ValueError, match=refusal):
        refuse_adoption(config.positions)
    refuse_adoption(swaps.strategy_checkpoint().config.positions)


def test_an_adopting_deployment_quotes_no_swap_and_its_validation_admits_none():
    market, config, state, seen = opening()

    # Two-sided inventory and no position would otherwise offer an exit quote. No
    # reader is given: a quote would have to read.
    assert observations.decision_quotes(None, config, state.owned[0], seen.pool) == {}
    assert (seen.entry_quote, seen.exit_quote, seen.rebalance_quote) == (None, None, None)
    swap = SwapExactInput[Target](
        target=config.target(ALLOCATION),
        amount=AssetAmount(asset=AssetType(USDC), amount=AMOUNT0),
        minimum_output=AssetAmount(asset=AssetType(WETH), amount=1),
        deadline=market.block.timestamp + 300,
    )
    _, step = validating(config, state, swap, seen)
    ready = observed(config, state.owned[0], market, tokens=(AMOUNT0, 0))
    # The capability admits a swap kind, but with no quote the gateway has none to admit.
    with pytest.raises(ValueError, match="swap requires its exact-size decision quote"):
        step(ready)


def test_a_swap_deployment_admits_no_mint():
    market, config, state, seen = swaps.admitted()
    opened = config_for(market, "open-liquidity")
    mint = liquidity_direct.intent(
        opened,
        (observed(opened, swaps.created(opened).owned[0], market),),
        stated("open-liquidity"),
    )
    with pytest.raises(ValueError, match="intent has no retained Uniswap capability"):
        connector_from_wire({"connector": CONNECTOR}).codec.capability.admit(
            state.capabilities, mint
        )


def test_adoption_takes_the_position_the_observation_read_from_the_chain():
    market, config, state, seen = adopting()
    held = state.owned[0]
    assert (held.position.nft, held.position.liquidity) == (nft(market), 900)
    # The fee checkpoint is the PoolManager's own, so uncollected fees are measured.
    assert (held.position.fee_growth, held.entry_complete, held.adopts) == (GROWTH, True, None)
    found = connector_from_wire({"connector": CONNECTOR})
    fresh = swaps.created(config).owned
    unmeasured = observed(config, fresh[0], market, position_liquidity=900, fee_error="unavailable")
    assert found.lifecycle.adopt(fresh, (unmeasured,))[0].position.fee_growth is None
    absent = observed(config, fresh[0], market)
    with pytest.raises(DataError, match="does not hold the NFT to adopt"):
        found.lifecycle.adopt(fresh, (absent,))


def test_adoption_attributes_stated_inventory_only_when_the_wallet_covers_it():
    market, config, state, seen = opening()
    found = connector_from_wire({"connector": CONNECTOR})
    assert found.lifecycle.adopt(state.owned, (seen,)) == state.owned
    short = observed(config, state.owned[0], market, wallets=(AMOUNT0, AMOUNT1 - 1))
    with pytest.raises(DataError, match=f"the wallet holds {AMOUNT1 - 1} base units") as refusal:
        found.lifecycle.adopt(state.owned, (short,))
    assert refusal.value.kind == "inventory" and WETH in str(refusal.value)


def test_the_first_observation_reads_the_nft_to_adopt_and_verifies_it(monkeypatch):
    market = swaps.resolved()
    config = config_for(market, "collect-liquidity-fees")
    owned = swaps.created(config).owned[0]
    monkeypatch.setattr(observations.reads, "fee_growth", lambda *a: (1, 2))
    monkeypatch.setattr(observations.reads, "position_growth", lambda *a: (900, GROWTH))
    evidence = observations.position_evidence(Manager(market), owned, market.block)
    assert evidence == {"position_liquidity": 900, "fee_growth": (1, 2), "position_growth": GROWTH}
    # The connector's own read refuses an NFT of another owner, pool key or range.
    target = config.target(ALLOCATION)
    foreign = (*abi.pool_key(market.pool)[:2], 3000, 60, abi.pool_key(market.pool)[4])
    for wrong in ({"owner": "0x" + "77" * 20}, {"key": foreign}, {"ticks": (-120, 240)}):
        with pytest.raises(DataError) as refusal:
            reads.position(Manager(market, **wrong), target, TOKEN, market.block)
        assert refusal.value.kind == "ownership"
    assert (
        observations.position_evidence(Manager(market), opening()[2].owned[0], market.block) == {}
    )


def shifted(price, bps):
    """A square-root price moved by `bps` basis points of the price, as the planner moves it."""
    return isqrt(price * price * (10000 + bps) // 10000)


def needed(liquidity, bps, *, price=2**96, ticks=(LOWER, UPPER)):
    """What `liquidity` in a range takes of each token at `price` moved by `bps`, rounded
    up as the PoolManager charges it."""
    bounds = sqrt_at_tick(ticks[0]), sqrt_at_tick(ticks[1])
    return principal_of(liquidity, shifted(price, bps), *bounds, up=True)


def fitted(amount0, amount1, *, price=2**96, ticks=(LOWER, UPPER), bps=50):
    """The most liquidity the amounts cover at both edges of `bps` around `price`."""
    bounds = sqrt_at_tick(ticks[0]), sqrt_at_tick(ticks[1])
    edges = shifted(price, -bps), shifted(price, bps)
    return min(liquidity_for(amount0, amount1, edge, *bounds) for edge in edges)


# The liquidity the tested amounts cover at the observed price, limited by the first
# token: what a strategy mints. An operator's mint is for FITTED, what they cover at
# both edges of the 50 bps slippage, and may take at most what FITTED needs there: of
# the first token at the low edge, of the second at the high edge.
MINTED = liquidity_for(AMOUNT0, AMOUNT1, 2**96, sqrt_at_tick(LOWER), sqrt_at_tick(UPPER))
FITTED = fitted(AMOUNT0, AMOUNT1)
MOST0, MOST1 = needed(FITTED, -50)[0], needed(FITTED, 50)[1]
WHOLE = ((UNLIMITED_PERMIT, FAR), (UNLIMITED_PERMIT, FAR))


def approved(config, state, market, **fields):
    """An observation over standing unlimited approvals, so the next step is the mint."""
    tokens = (UNLIMITED_TOKEN, UNLIMITED_TOKEN)
    return observed(config, state.owned[0], market, tokens=tokens, permits=WHOLE, **fields)


def test_the_open_intent_states_the_whole_inventory_and_its_mint_takes_a_bounded_part():
    market, config, state, seen = opening()
    intent = liquidity_direct.intent(config, (seen,), stated("open-liquidity"))
    assert (intent.kind, intent.range) == ("open_liquidity", None)
    assert (intent.maximum0.amount, intent.maximum1.amount) == (AMOUNT0, AMOUNT1)
    assert intent.deadline == market.block.timestamp + 300
    _, step = validating(config, state, intent, seen)
    mint = step(approved(config, state, market))
    assert (mint.liquidity, mint.maximum0.amount, mint.maximum1.amount) == (FITTED, MOST0, MOST1)
    assert needed(FITTED, 0)[1] < MOST1 < AMOUNT1
    assert needed(FITTED, 0)[0] < MOST0 <= AMOUNT0
    with pytest.raises(ValueError, match="does not own the position the command names"):
        liquidity_direct.intent(config, (seen,), stated("close-liquidity"))
    # A range beside the price takes one token only; stating only the other adds nothing.
    beside = config_for(market, "open-liquidity", tick_lower=600, tick_upper=1200, amount0=0)
    owned = swaps.created(beside).owned[0]
    with pytest.raises(ValueError, match="at the pool's tick 0 the range 600 to 1200 takes only"):
        liquidity_direct.intent(
            beside, (observed(beside, owned, market),), stated("open-liquidity")
        )


def test_an_open_is_two_approvals_per_token_then_the_mint():
    market, config, state, seen = opening()
    intent = liquidity_direct.intent(config, (seen,), stated("open-liquidity"))
    _, step = validating(config, state, intent, seen)
    contracts, owned, deadline = (
        config.target(ALLOCATION).contracts,
        state.owned[0],
        intent.deadline,
    )
    first = step(seen)
    assert (first.kind, first.spender, first.amount) == (
        "approve_erc20",
        contracts.permit2,
        AMOUNT0,
    )
    second = step(observed(config, owned, market, tokens=(AMOUNT0, 0)))
    assert (second.kind, second.spender) == ("approve_permit2", contracts.position_manager)
    assert (second.amount, second.expiration) == (AMOUNT0, deadline)
    half = ((AMOUNT0, deadline), (0, 0))
    third = step(observed(config, owned, market, tokens=(AMOUNT0, 0), permits=half))
    # Each approval is for the stated amount, not for what this observation's mint may take.
    assert (third.kind, str(third.asset), third.amount) == ("approve_erc20", WETH, AMOUNT1)
    both = ((AMOUNT0, deadline), (AMOUNT1, deadline))
    mint = step(observed(config, owned, market, tokens=(AMOUNT0, AMOUNT1), permits=both))
    assert (mint.kind, mint.maximum0.amount, mint.maximum1.amount) == ("mint", MOST0, MOST1)
    assert MINTED > mint.liquidity == FITTED > 0


def surplus_deployment(amount0=AMOUNT0, amount1=AMOUNT1 * 1000, **ticks):
    """An open with far more of the second token stated than the range takes."""
    market = swaps.resolved()
    request = stated("open-liquidity", amount0=amount0, amount1=amount1, **ticks)
    config = config_for(market, "open-liquidity", amount0=amount0, amount1=amount1, **ticks)
    state = swaps.created(config)
    seen = observed(config, state.owned[0], market, wallets=(amount0, amount1))
    intent = liquidity_direct.intent(config, (seen,), request)
    return market, config, state, seen, intent


def test_a_mint_cannot_take_the_stated_surplus_beyond_the_price_tolerance():
    surplus = AMOUNT1 * 1000
    market, config, state, seen, intent = surplus_deployment()
    ready = approved(config, state, market, wallets=(AMOUNT0, surplus))

    # A strategy's mint offers its whole inventory: the PositionManager would let it
    # take all the range can hold of the second token, whatever price it is mined at.
    _, plan = validating(config, state, intent, seen, operator=False)
    loose = plan(ready)
    assert (loose.liquidity, loose.maximum1.amount) == (MINTED, surplus)
    assert needed(MINTED, 10**6)[1] < surplus

    # An operator's mint of the same intent is for the liquidity the amounts cover at
    # both edges of the slippage, and may take what that needs there: inside the
    # slippage the mint fits in both directions, beyond it the mint reverts. In this
    # range of about 6% either side, a slippage of 50 bps costs about 8% of the liquidity.
    _, step = validating(config, state, intent, seen)
    mint = step(ready)
    assert (mint.liquidity, mint.maximum0.amount, mint.maximum1.amount) == (FITTED, MOST0, MOST1)
    assert MINTED * 92 // 100 < FITTED < MINTED * 93 // 100
    assert needed(FITTED, 50)[1] <= MOST1 < needed(FITTED, 51)[1]
    assert needed(FITTED, -50)[0] <= MOST0 < needed(FITTED, -51)[0]
    assert MOST0 <= AMOUNT0 and MOST1 < surplus


def fits(mint, bps, *, price=2**96, ticks=(LOWER, UPPER)):
    """Whether the PositionManager would let the mint settle at `price` moved by `bps`."""
    need = needed(mint.liquidity, bps, price=price, ticks=ticks)
    return need[0] <= mint.maximum0.amount and need[1] <= mint.maximum1.amount


# The first token limits the liquidity, then the second, then neither has a surplus.
LIMITED = [(AMOUNT0, AMOUNT1 * 1000), (AMOUNT0 * 1000, AMOUNT1), (10**18, 10**18)]


@pytest.mark.parametrize("amounts", LIMITED)
@pytest.mark.parametrize("planned_at", [-49, 0, 49])
def test_a_mint_fits_its_stated_amounts_at_every_price_within_the_slippage(amounts, planned_at):
    # The decision is observed at one price and the mint step planned at another, at
    # most at the edge of what the gateway's price-movement check still admits.
    market, config, state, seen, intent = surplus_deployment(*amounts)
    price = shifted(2**96, planned_at)
    _, step = validating(config, state, intent, seen)
    mint = step(approved(config, state, market, wallets=amounts, sqrt_price=price))
    # Neither maximum exceeds what the operator stated, and the liquidity is no more
    # than a mint for the whole amounts at the planned price would have had.
    assert mint.maximum0.amount <= amounts[0] and mint.maximum1.amount <= amounts[1]
    bounds = sqrt_at_tick(LOWER), sqrt_at_tick(UPPER)
    whole = liquidity_for(*amounts, price, *bounds)
    assert whole * 90 // 100 < mint.liquidity == fitted(*amounts, price=price) < whole
    # A move of the price towards either token inside the slippage fits the maximums,
    # around the price the step was planned at, not the one the command decided at.
    assert all(fits(mint, bps, price=price) for bps in range(-50, 51))
    # Past the slippage the mint reverts, in both directions: each maximum is the need
    # at its own edge. A whole basis point further always needs more than the maximum.
    assert not fits(mint, -52, price=price) and not fits(mint, 52, price=price)


def test_a_price_beyond_the_slippage_of_the_decision_is_refused_before_the_mint():
    market, config, state, seen, intent = surplus_deployment()
    _, step = validating(config, state, intent, seen)
    wallets = (AMOUNT0, AMOUNT1 * 1000)
    for bps in (-51, 51):
        moved = approved(config, state, market, wallets=wallets, sqrt_price=shifted(2**96, bps))
        with pytest.raises(DataError, match="pool price moved beyond the retained mint tolerance"):
            step(moved)


def stating(*amounts, **ticks):
    """An open that states exactly these two amounts, either of which may be zero."""
    market = swaps.resolved()
    said = {"amount0": amounts[0], "amount1": amounts[1], **ticks}
    config = config_for(market, "open-liquidity", **said)
    state = swaps.created(config)
    seen = observed(config, state.owned[0], market, wallets=amounts)
    return market, config, state, seen, stated("open-liquidity", **said)


# A range that starts ten ticks, about ten basis points, above the price: inside the
# slippage of 50 the price can enter it, where it takes both tokens.
ABOVE = {"tick_lower": 10, "tick_upper": 600}


def test_one_stated_amount_beside_a_range_inside_the_slippage_is_a_one_sided_order():
    market, config, state, seen, request = stating(AMOUNT0, 0, **ABOVE)
    intent = liquidity_direct.intent(config, (seen,), request)
    _, step = validating(config, state, intent, seen)
    steps = walked(config, state, market, step, [2**96] * 3, wallets=(AMOUNT0, 0))
    assert [s.kind for s in steps] == ["approve_erc20", "approve_permit2", "mint"]
    mint = steps[-1]
    # The mint is for all the one amount covers at the observed price, as a strategy's
    # is, and may take none of the other token.
    bounds = sqrt_at_tick(10), sqrt_at_tick(600)
    whole = liquidity_for(AMOUNT0, 0, 2**96, *bounds)
    assert mint.liquidity == whole > 0
    taken = needed(whole, 0, ticks=(10, 600))[0]
    assert (mint.maximum0.amount, mint.maximum1.amount) == (taken, 0)
    assert AMOUNT0 - 1 <= taken <= AMOUNT0
    # It takes the same at every price below the range and reverts once the price has
    # entered it, where it would need the second token.
    assert fits(mint, 0, ticks=(10, 600)) and fits(mint, -5000, ticks=(10, 600))
    assert not fits(mint, 20, ticks=(10, 600))


def test_a_one_sided_order_plans_nothing_once_the_price_has_entered_its_range():
    market, config, state, seen, request = stating(AMOUNT0, 0, **ABOVE)
    intent = liquidity_direct.intent(config, (seen,), request)
    _, step = validating(config, state, intent, seen)
    # Twenty basis points up the price is inside the range and inside the slippage of
    # the decision. The one amount covers no liquidity there: no approval and no mint.
    entered = observed(
        config, state.owned[0], market, wallets=(AMOUNT0, 0), sqrt_price=shifted(2**96, 20)
    )
    with pytest.raises(DataError, match="cannot mint positive liquidity"):
        step(entered)


def test_both_amounts_beside_a_range_inside_the_slippage_are_sized_for_the_price_entering():
    market, config, state, seen, request = stating(AMOUNT0, AMOUNT1, **ABOVE)
    intent = liquidity_direct.intent(config, (seen,), request)
    _, step = validating(config, state, intent, seen)
    mint = step(approved(config, state, market, wallets=(AMOUNT0, AMOUNT1)))
    assert 0 < mint.liquidity == fitted(AMOUNT0, AMOUNT1, ticks=(10, 600))
    assert mint.maximum1.amount > 0
    assert all(fits(mint, bps, ticks=(10, 600)) for bps in range(-50, 51))


def test_one_stated_amount_inside_the_range_is_refused_when_the_command_is_decided():
    market, config, _, seen, request = stating(AMOUNT0, 0)
    with pytest.raises(ValueError, match="at the pool's tick 0 the range -600 to 600 takes both"):
        liquidity_direct.intent(config, (seen,), request)


def test_amounts_too_small_for_an_edge_of_the_slippage_are_refused_as_too_small():
    # Over the whole tick range one base unit of the first token covers one unit of
    # liquidity at the observed price and none at the low edge of the slippage.
    wide = {"tick_lower": -887220, "tick_upper": 887220}
    market, config, _, seen, request = stating(1, 10**18, **wide)
    bounds = sqrt_at_tick(-887220), sqrt_at_tick(887220)
    assert liquidity_for(1, 10**18, 2**96, *bounds) == 1
    with pytest.raises(ValueError, match="too small to add liquidity at every price") as refused:
        liquidity_direct.intent(config, (seen,), request)
    assert "larger amounts" in str(refused.value) and "both" not in str(refused.value)


def walked(config, state, market, step, prices, *, wallets, tokens=(0, 0), permits=None):
    """Plan and mine one step per observed price, as a direct command does, up to the mint.

    Returns the planned steps. An approval is mined into the allowances the next
    observation reads; the walk ends at the mint or with the last price.
    """
    assets = [str(asset) for asset in config.target(ALLOCATION).assets]
    tokens, permits, steps = list(tokens), list(permits or ((0, 0), (0, 0))), []
    for price in prices:
        granted = {"tokens": tuple(tokens), "permits": tuple(permits)}
        seen = observed(
            config, state.owned[0], market, wallets=wallets, sqrt_price=price, **granted
        )
        steps.append(step(seen))
        planned = steps[-1]
        if planned.kind == "mint":
            break
        index = assets.index(str(planned.asset))
        if planned.kind == "approve_erc20":
            tokens[index] = planned.amount
        else:
            permits[index] = (planned.amount, planned.expiration)
    return steps


def one_way(steps=8, bps=5):
    """Prices that only rise, each step further from the decision's, inside the slippage."""
    return [shifted(2**96, bps * turn) for turn in range(steps)]


def random_walk(seed, steps=12, bps=2, within=48):
    """A walk of `bps` per step that stays within `within` of the decision's price."""
    from random import Random

    choose, offset, prices = Random(seed), 0, []
    for _ in range(steps):
        prices.append(shifted(2**96, offset))
        offset = max(-within, min(within, offset + choose.choice((-bps, bps))))
    return prices


DRIFTS = [one_way(), one_way(bps=-5), *(random_walk(seed) for seed in range(20))]


@pytest.mark.parametrize("prices", DRIFTS)
def test_a_price_that_drifts_between_the_steps_plans_no_approval_again(prices):
    surplus = AMOUNT1 * 1000
    market, config, state, seen, intent = surplus_deployment()
    _, step = validating(config, state, intent, seen)
    steps = walked(config, state, market, step, prices, wallets=(AMOUNT0, surplus))
    manager = config.target(ALLOCATION).contracts.position_manager
    # One approval to Permit2 and one Permit2 allowance per token, each for the stated
    # amount, then the mint: no observation's maximum exceeds the stated amount.
    assert [(s.kind, str(s.asset), s.amount) for s in steps[:-1]] == [
        ("approve_erc20", USDC, AMOUNT0),
        ("approve_permit2", USDC, AMOUNT0),
        ("approve_erc20", WETH, surplus),
        ("approve_permit2", WETH, surplus),
    ]
    assert {s.spender for s in steps[:-1] if s.kind == "approve_permit2"} == {manager}
    mint = steps[-1]
    assert mint.kind == "mint"
    assert mint.maximum0.amount <= AMOUNT0 and mint.maximum1.amount < surplus


def test_standing_approvals_of_the_stated_amounts_plan_no_approval_at_any_admitted_price():
    surplus = AMOUNT1 * 1000
    market, config, state, seen, intent = surplus_deployment()
    _, step = validating(config, state, intent, seen)
    standing = {
        "tokens": (AMOUNT0, surplus),
        "permits": ((AMOUNT0, intent.deadline), (surplus, intent.deadline)),
    }
    for bps in (-49, -1, 0, 1, 49):
        steps = walked(
            config,
            state,
            market,
            step,
            [shifted(2**96, bps)],
            wallets=(AMOUNT0, surplus),
            **standing,
        )
        assert [s.kind for s in steps] == ["mint"]
    # One base unit less than the stated amount is approved again, for the stated amount.
    short = {**standing, "tokens": (AMOUNT0, surplus - 1)}
    (again,) = walked(config, state, market, step, [2**96], wallets=(AMOUNT0, surplus), **short)
    assert (again.kind, str(again.asset), again.amount) == ("approve_erc20", WETH, surplus)


def test_a_token_the_mint_may_take_none_of_is_not_approved():
    ticks = {"tick_lower": 600, "tick_upper": 1200}
    market, config, state, seen, intent = surplus_deployment(amount1=AMOUNT1, **ticks)
    _, step = validating(config, state, intent, seen)
    steps = walked(config, state, market, step, [2**96] * 4, wallets=(AMOUNT0, AMOUNT1))
    # The range lies above the price and beyond the slippage: the mint takes the first
    # token only, so the stated amount of the second is approved to nobody.
    assert [(s.kind, str(getattr(s, "asset", ""))) for s in steps] == [
        ("approve_erc20", USDC),
        ("approve_permit2", USDC),
        ("mint", ""),
    ]
    assert steps[0].amount == steps[1].amount == AMOUNT0


def test_the_gateway_refuses_an_approval_of_another_amount_than_the_stated_one():
    market, config, state, seen, intent = surplus_deployment()
    _, step = validating(config, state, intent, seen)
    owned, wallets, surplus = state.owned[0], (AMOUNT0, AMOUNT1 * 1000), AMOUNT1 * 1000
    first = step(observed(config, owned, market, wallets=wallets))
    assert (first.kind, first.amount) == ("approve_erc20", AMOUNT0)
    half = {"tokens": (AMOUNT0, 0), "permits": ((AMOUNT0, intent.deadline), (0, 0))}
    before = observed(config, owned, market, wallets=wallets, **half)
    stated_step = step(before)
    assert (str(stated_step.asset), stated_step.amount) == (WETH, surplus)
    # Above the stated amount, and the observation's own smaller maximum, are both
    # another operation than the one the gateway derives from the retained intent.
    for amount in (surplus + 1, MOST1, UNLIMITED_TOKEN):
        with pytest.raises(ValueError, match="operation differs from its retained economic"):
            step(before, stated_step.model_copy(update={"amount": amount}))
    permit = step(
        observed(
            config,
            owned,
            market,
            wallets=wallets,
            tokens=(AMOUNT0, surplus),
            permits=half["permits"],
        )
    )
    assert (permit.kind, permit.amount) == ("approve_permit2", surplus)
    with pytest.raises(ValueError, match="operation differs from its retained economic"):
        step(before, permit.model_copy(update={"amount": surplus + 1}))
    # The stated amount to another spender is another operation too: the token's
    # approval to anyone but Permit2, the Permit2 allowance to anyone but the manager.
    contracts = config.target(ALLOCATION).contracts
    assert (stated_step.spender, permit.spender) == (contracts.permit2, contracts.position_manager)
    for planned, other in ((stated_step, contracts.router), (permit, contracts.router)):
        with pytest.raises(ValueError, match="operation differs from its retained economic"):
            step(before, planned.model_copy(update={"spender": other}))
    with pytest.raises(ValueError, match="operation differs from its retained economic"):
        step(before, stated_step.model_copy(update={"spender": WALLET.address}))


# What a strategy's planning gave for these walks before an operator's approvals and
# liquidity took rules of their own: the liquidity of the mint at the fifth price.
STRATEGY_MINTS = [(one_way(), 175103), (one_way(bps=-5), 163641), (random_walk(7), 169187)]


@pytest.mark.parametrize(("prices", "liquidity"), STRATEGY_MINTS)
def test_a_strategys_mint_still_approves_and_offers_its_whole_amounts(prices, liquidity):
    surplus = AMOUNT1 * 1000
    market, config, state, seen, intent = surplus_deployment()
    _, step = validating(config, state, intent, seen, operator=False)
    steps = walked(config, state, market, step, prices, wallets=(AMOUNT0, surplus))
    assert [(s.kind, str(s.asset), s.amount) for s in steps[:-1]] == [
        ("approve_erc20", USDC, AMOUNT0),
        ("approve_permit2", USDC, AMOUNT0),
        ("approve_erc20", WETH, surplus),
        ("approve_permit2", WETH, surplus),
    ]
    mint = steps[-1]
    assert (mint.kind, mint.liquidity) == ("mint", liquidity)
    assert (mint.maximum0.amount, mint.maximum1.amount) == (AMOUNT0, surplus)
    bounds = sqrt_at_tick(LOWER), sqrt_at_tick(UPPER)
    assert liquidity == liquidity_for(AMOUNT0, surplus, prices[4], *bounds)


def test_a_tolerance_that_reaches_a_range_bound_leaves_the_range_as_the_only_bound():
    # A range of ten ticks either side, about ten basis points, inside the tolerance.
    ticks = {"tick_lower": -10, "tick_upper": 10}
    market, config, state, seen, intent = surplus_deployment(**ticks)
    _, step = validating(config, state, intent, seen)
    mint = step(approved(config, state, market, wallets=(AMOUNT0, AMOUNT1 * 1000)))
    span = (-10, 10)
    # Both edges of the slippage lie beyond the range, so the liquidity is what the
    # first token covers of the whole range, about half of what it covers at the price
    # in the middle of it.
    assert mint.liquidity == fitted(AMOUNT0, AMOUNT1 * 1000, ticks=span)
    whole = liquidity_for(AMOUNT0, AMOUNT1 * 1000, 2**96, sqrt_at_tick(-10), sqrt_at_tick(10))
    assert whole * 49 // 100 < mint.liquidity < whole * 51 // 100
    # Each maximum is all the range holds of that token at this liquidity, which is
    # what the mint takes at every price beyond that bound: no price reverts it.
    assert mint.maximum1.amount == needed(mint.liquidity, 50, ticks=span)[1]
    assert mint.maximum1.amount == needed(mint.liquidity, 10**6, ticks=span)[1]
    assert mint.maximum1.amount < AMOUNT1 * 1000
    assert mint.maximum0.amount == needed(mint.liquidity, -(10**4) + 1, ticks=span)[0] <= AMOUNT0
    assert all(fits(mint, bps, ticks=span) for bps in (-9999, -50, 0, 50, 10**6))


def test_a_range_beside_the_price_takes_one_token_and_reverts_only_once_the_price_enters():
    ticks = {"tick_lower": 600, "tick_upper": 1200}
    market, config, state, seen, intent = surplus_deployment(amount1=AMOUNT1, **ticks)
    _, step = validating(config, state, intent, seen)
    mint = step(approved(config, state, market, wallets=(AMOUNT0, AMOUNT1)))
    span = (600, 1200)
    # Below the range it takes the first token only, the same amount at every price
    # there, so no lower price reverts it.
    held = needed(mint.liquidity, 0, ticks=span)[0]
    assert (mint.maximum0.amount, mint.maximum1.amount) == (held, 0)
    assert needed(mint.liquidity, -5000, ticks=span)[0] == held <= AMOUNT0
    # A price that enters the range needs some of the second token, of which it may take none.
    assert needed(mint.liquidity, 700, ticks=span)[1] > 0


def test_standing_unlimited_approvals_serve_the_mint_and_a_lapsing_one_is_renewed():
    market, config, state, seen = opening()
    intent = liquidity_direct.intent(config, (seen,), stated("open-liquidity"))
    _, step = validating(config, state, intent, seen)
    owned, unlimited = state.owned[0], (UNLIMITED_TOKEN, UNLIMITED_TOKEN)
    whole = ((UNLIMITED_PERMIT, FAR), (UNLIMITED_PERMIT, FAR))
    assert step(observed(config, owned, market, tokens=unlimited, permits=whole)).kind == "mint"
    lapsing = ((UNLIMITED_PERMIT, intent.deadline - 1), (UNLIMITED_PERMIT, FAR))
    renewed = step(observed(config, owned, market, tokens=unlimited, permits=lapsing))
    assert (renewed.kind, renewed.amount, renewed.expiration) == (
        "approve_permit2",
        AMOUNT0,
        intent.deadline,
    )


def test_a_mint_beyond_the_stated_amounts_or_range_is_refused():
    market, config, state, seen = opening()
    intent = liquidity_direct.intent(config, (seen,), stated("open-liquidity"))
    deciding, step = validating(config, state, intent, seen)
    whole = ((UNLIMITED_PERMIT, FAR), (UNLIMITED_PERMIT, FAR))
    ready = observed(
        config, state.owned[0], market, tokens=(UNLIMITED_TOKEN, UNLIMITED_TOKEN), permits=whole
    )
    mint = step(ready)
    # One base unit above a stated amount is more than the attributed inventory.
    larger = intent.model_copy(
        update={"maximum1": AssetAmount(asset=AssetType(WETH), amount=AMOUNT1 + 1)}
    )
    deciding.decision = SimpleNamespace(intent=larger, observations=(seen,))
    with pytest.raises(DataError, match="mint exceeds the attributed inventory"):
        step(ready)
    # Another range than the stated one is not the allocation's.
    deciding.decision = SimpleNamespace(intent=intent, observations=(seen,))
    bound = config.target(ALLOCATION)
    shifted = bound.model_copy(update={"range": bound.range.model_copy(update={"upper": 1200})})
    with pytest.raises(ValueError, match="operation and observation require the bound target"):
        step(ready, mint.model_copy(update={"target": shifted}))
    with pytest.raises(ValueError, match="operation differs from its retained economic intent"):
        step(ready, mint.model_copy(update={"liquidity": mint.liquidity + 1}))
    # Another pool key is another target as well.
    other = bound.model_copy(update={"pool": bound.pool.model_copy(update={"fee": 3000})})
    with pytest.raises(ValueError, match="operation and observation require the bound target"):
        step(ready, mint.model_copy(update={"target": other}))


@pytest.mark.parametrize("action", ["collect-liquidity-fees", "close-liquidity"])
def test_a_position_command_acts_on_the_adopted_nft_and_no_other(action):
    market, config, state, seen = adopting(action)
    intent = liquidity_direct.intent(config, (seen,), stated(action))
    _, step = validating(config, state, intent, seen)
    planned = step(seen)
    assert (planned.nft, planned.deadline) == (nft(market), market.block.timestamp + 300)
    assert isinstance(planned, Collect if action == "collect-liquidity-fees" else Burn)
    with pytest.raises(ValueError, match="operation differs from its retained economic intent"):
        step(seen, planned.model_copy(update={"nft": nft(market, TOKEN + 1)}))
    with pytest.raises(ValueError, match="does not own the position the command names"):
        liquidity_direct.intent(config, (seen,), stated(action, token_id=TOKEN + 1))


def revoking(**granted):
    """A revocation deployment with the observation its request is admitted with."""
    market = swaps.resolved()
    config = config_for(market, "revoke-exchange")
    state = swaps.created(config)
    return market, config, state, observed(config, state.owned[0], market, **granted)


def test_a_revocation_states_no_range_no_inventory_and_no_nft():
    market, config, state, _ = revoking()
    (allocation,) = config.allocations
    assert (allocation.range, allocation.band, allocation.entry_swap_bps) == (None, None, 0)
    assert (allocation.capital.amount, allocation.adopt.counter, allocation.adopt.nft) == (
        0,
        0,
        None,
    )
    assert (allocation.slippage_bps, allocation.deadline_seconds) == (0, 300)
    # No read of an NFT builds it, and its deployment owns and reports no position.
    built = positions(market, "revoke-exchange", reader=object())["allocations"][0]
    assert (built["range"], built["adopt"]) == (None, {"counter": 0, "nft": None})
    owned = state.owned[0]
    assert (owned.position, owned.adopts, owned.target.liquidity_enabled) == (None, None, False)
    assert set(direct.binding(CONNECTOR).position(state)) == {"inventory", "allowances"}


def revoked(config, state, seen):
    """Every step a revocation plans from one observation, each checked as the gateway
    checks it and applied as its reconciliation models it."""
    intent = liquidity_direct.intent(config, (seen,), stated("revoke-exchange"))
    found = connector_from_wire({"connector": CONNECTOR})
    found.codec.capability.admit(state.capabilities, intent)
    assert intent.kind == "revoke_exchange" and not found.lifecycle.increases_exposure(intent)
    _, step = validating(config, state, intent, seen)
    steps = []
    while seen.needs_cleanup:
        planned = step(seen)
        after = reconciliation.allowance_after(seen, planned, (0, 0), seen.block.timestamp)
        pending = SimpleNamespace(before=seen, operation=planned)
        seen = seen.model_copy(update={"allowances": after})
        assert reconciliation.allowances_reconcile(pending, seen, (0, 0), True)
        steps.append(planned)
    return steps, seen


def test_a_revocation_zeroes_the_approvals_to_permit2_and_both_permit2_allowances():
    market = swaps.resolved()
    soon, past = market.block.timestamp + 100, market.block.timestamp - 1
    # A mint's leftover in the first token; in the second an unlimited approval, a
    # lapsed allowance to the router that still holds an amount, and an unexpired one
    # to the manager that holds none.
    _, config, state, seen = revoking(
        tokens=(7, UNLIMITED_TOKEN),
        permits=((7, soon), (0, soon)),
        routed=((0, 0), (UNLIMITED_PERMIT, past)),
    )
    steps, after = revoked(config, state, seen)
    contracts = config.target(ALLOCATION).contracts
    assert [(s.kind, str(s.asset), s.spender) for s in steps] == [
        ("revoke_erc20", USDC, contracts.permit2),
        ("revoke_permit2", USDC, contracts.position_manager),
        ("revoke_erc20", WETH, contracts.permit2),
        ("revoke_permit2", WETH, contracts.router),
        ("revoke_permit2", WETH, contracts.position_manager),
    ]
    assert {(s.amount, s.expiration) for s in steps} == {(0, None), (0, 0)}
    # Permit2 writes the block's own time for an expiration of zero: nothing outlasts it.
    assert not after.needs_cleanup and not any(item.amount for item in after.allowances)
    assert {a.expiration for a in after.allowances} == {None, 0, market.block.timestamp}
    # Each step is the connector's own call: an ERC-20 approve, or Permit2's approve.
    call = connector_from_wire({"connector": CONNECTOR}).execution.call
    assert [call(config, s).to for s in steps] == [
        USDC.rsplit(":", 1)[1],
        contracts.permit2,
        WETH.rsplit(":", 1)[1],
        contracts.permit2,
        contracts.permit2,
    ]
    closed = RevokeExchange[Target](target=after.target)
    with pytest.raises(ValueError, match="spending authority is already closed"):
        validating(config, state, closed, after)[1](after)


def test_a_revocation_is_already_complete_only_when_the_cleanup_has_nothing_to_clear():
    market = swaps.resolved()
    now = market.block.timestamp
    # Nothing at all, and Permit2 allowances that hold no amount and have expired.
    for granted in ({}, {"permits": ((0, now), (0, 0)), "routed": ((0, 0), (0, now - 1))}):
        _, config, _, bare = revoking(**granted)
        assert not bare.needs_cleanup
        with pytest.raises(AlreadyComplete) as done:
            liquidity_direct.intent(config, (bare,), stated("revoke-exchange"))
        assert str(done.value) == NOTHING_TO_REVOKE
    # A single base unit left to Permit2 is revoked.
    _, config, state, seen = revoking(tokens=(0, 1))
    assert [s.kind for s in revoked(config, state, seen)[0]] == ["revoke_erc20"]


def test_a_spent_permit2_allowance_that_has_not_expired_is_revoked_and_reported():
    """What a completed swap leaves until its deadline: no amount, and an expiration
    still ahead. A strategy's start is refused on it, so the revocation clears it."""
    market = swaps.resolved()
    soon = market.block.timestamp + 100
    _, config, state, seen = revoking(routed=((0, soon), (0, 0)))
    found = connector_from_wire({"connector": CONNECTOR})
    with pytest.raises(ValueError, match="cannot adopt pre-existing spending authority"):
        found.lifecycle.validate_initial(state, (seen,))
    steps, after = revoked(config, state, seen)
    contracts = config.target(ALLOCATION).contracts
    assert [(s.kind, str(s.asset), s.spender, s.amount, s.expiration) for s in steps] == [
        ("revoke_permit2", USDC, contracts.router, 0, 0)
    ]
    found.lifecycle.validate_initial(state, (after,))
    # The result lists it apart from the allowances that hold an amount, until it is
    # expired; an expired one is not listed.
    report = direct.binding(CONNECTOR).position
    standing = report(state.model_copy(update={"initialized": True, "baseline": (seen,)}))
    assert (standing["allowances"], standing["permit2_unexpired"]) == (
        [],
        [{"asset": USDC, "spender": contracts.router, "expiration": soon}],
    )
    cleared = report(state.model_copy(update={"initialized": True, "baseline": (after,)}))
    assert cleared == {"inventory": standing["inventory"], "allowances": []}


def test_the_note_names_the_shared_approvals_to_permit2_a_revocation_zeroes():
    note = direct.binding(CONNECTOR).note
    market = swaps.resolved()
    soon = market.block.timestamp + 100
    _, config, _, seen = revoking(tokens=(7, 0), permits=((7, soon), (0, 0)))
    text = note(config, (seen,), stated("revoke-exchange"))
    assert f"sets the wallet's ERC-20 approval to Permit2 to zero for {USDC}." in text
    assert WETH not in text
    assert "every other application that spends these tokens from this wallet" in text
    _, config, _, both = revoking(tokens=(7, UNLIMITED_TOKEN))
    assert f"for {USDC} and {WETH}." in note(config, (both,), stated("revoke-exchange"))
    # Only Permit2's own allowances stand: nothing shared is touched, so nothing is noted.
    _, config, _, own = revoking(permits=((7, soon), (0, 0)))
    assert note(config, (own,), stated("revoke-exchange")) is None
    # No other command zeroes the approval.
    _, opening_config, _, minting = opening()
    assert note(opening_config, (minting,), stated("open-liquidity")) is None
    assert note(None, (), ActionRequest("swap", 5)) is None


def test_a_revocation_deployment_admits_no_mint_and_no_position_command():
    _, config, state, seen = revoking(tokens=(7, 0))
    assert (seen.entry_quote, seen.exit_quote, seen.rebalance_quote) == (None, None, None)
    for action in ("collect-liquidity-fees", "close-liquidity"):
        with pytest.raises(ValueError, match="does not own the position the command names"):
            liquidity_direct.intent(config, (seen,), stated(action))
    _, minting_config, _, minting = opening()
    mint = liquidity_direct.intent(minting_config, (minting,), stated("open-liquidity"))
    admit = connector_from_wire({"connector": CONNECTOR}).codec.capability.admit
    with pytest.raises(ValueError, match="intent has no retained Uniswap capability"):
        admit(state.capabilities, mint)


def test_the_gateway_admits_a_revocation_of_what_the_wallet_left(tmp_path):
    market, config, _, _ = revoking()
    desk = desk_over(tmp_path, config, lambda owned: observed(config, owned, market, tokens=(7, 0)))
    record = desk.runtime().submit(
        lambda state, seen: liquidity_direct.intent(state.config, seen, stated("revoke-exchange"))
    )
    held = desk.store.load()
    assert (record.intent.kind, record.trigger.kind) == ("revoke_exchange", "operator")
    assert (held.decision, held.owned[0].position) == (record, None)


def test_a_close_states_its_minimum_outputs_from_the_principal_less_the_slippage():
    market, config, state, seen = adopting("close-liquidity")
    intent = liquidity_direct.intent(config, (seen,), stated("close-liquidity"))
    principal = principal_of(900, 2**96, sqrt_at_tick(LOWER), sqrt_at_tick(UPPER))
    assert (intent.minimum0.amount, intent.minimum1.amount) == tuple(
        value * 9950 // 10000 for value in principal
    )
    deciding, step = validating(config, state, intent, seen)
    burn = step(seen)
    assert (burn.kind, burn.liquidity) == ("burn", 900)
    looser = intent.model_copy(update={"minimum0": AssetAmount(asset=AssetType(USDC), amount=0)})
    deciding.decision = SimpleNamespace(intent=looser, observations=(seen,))
    with pytest.raises(ValueError, match="close minima widen the configured slippage limit"):
        step(seen)


def mined_mint(before, after, *, used=(AMOUNT0 - 7, AMOUNT1 - 9)):
    """The connector's own allowance reconciliation over a mined mint that used `used`.

    `before` and `after` are, per token, the ERC-20 approval to Permit2 and the Permit2
    allowance to the position manager.
    """
    market, config, state, _ = opening()
    target = config.target(ALLOCATION)

    def seen(pairs):
        tokens = tuple(pair[0] for pair in pairs)
        permits = tuple((pair[1], FAR) for pair in pairs)
        return observed(config, state.owned[0], market, tokens=tokens, permits=permits)

    operation = Mint(
        target=target,
        liquidity=1,
        maximum0=AssetAmount(asset=AssetType(USDC), amount=AMOUNT0),
        maximum1=AssetAmount(asset=AssetType(WETH), amount=AMOUNT1),
        deadline=market.block.timestamp + 300,
    )
    pending = SimpleNamespace(before=seen(before), operation=operation)
    deltas = (-used[0], -used[1])
    return reconciliation.allowances_reconcile(pending, seen(after), deltas, True)


def test_a_mint_lowers_finite_allowances_by_what_it_took_and_leaves_unlimited_ones():
    exact = ((AMOUNT0, AMOUNT0), (AMOUNT1, AMOUNT1))
    assert mined_mint(exact, ((7, 7), (9, 9)))
    # What the mint did not take stays approved; an allowance that did not fall is refused.
    assert not mined_mint(exact, exact)
    assert not mined_mint(exact, ((7, 7), (9, AMOUNT1)))
    whole = ((UNLIMITED_TOKEN, UNLIMITED_PERMIT), (UNLIMITED_TOKEN, UNLIMITED_PERMIT))
    assert mined_mint(whole, whole)
    lowered = (
        (UNLIMITED_TOKEN - AMOUNT0 + 7, UNLIMITED_PERMIT),
        (UNLIMITED_TOKEN, UNLIMITED_PERMIT),
    )
    assert mined_mint(whole, lowered)
    assert not mined_mint(whole, ((UNLIMITED_TOKEN, UNLIMITED_PERMIT - 1), whole[1]))


def test_the_result_reports_the_position_what_moved_and_the_allowances():
    market, config, state, seen = adopting()
    report = direct.binding(CONNECTOR).position
    held = report(state)
    assert held["position"] == {
        "nft": str(nft(market)),
        "token_id": str(TOKEN),
        "range": {"lower": LOWER, "upper": UPPER},
        "liquidity": "900",
    }
    zero = [{"asset": USDC, "amount": "0"}, {"asset": WETH, "amount": "0"}]
    assert (held["moved"], held["inventory"], held["allowances"]) == (zero, zero, [])
    # Mined steps add up; a reverted one moved nothing.
    left = observed(config, state.owned[0], market, tokens=(7, 0), permits=((7, 1234), (0, 0)))
    steps = (
        SimpleNamespace(success=True, delta0=-40, delta1=-60, after=seen),
        SimpleNamespace(success=False, delta0=-1, delta1=-1, after=seen),
        SimpleNamespace(success=True, delta0=5, delta1=0, after=left),
    )
    after = report(SimpleNamespace(owned=state.owned, baseline=(), outcomes=steps))
    assert [item["amount"] for item in after["moved"]] == ["-35", "-60"]
    contracts = config.target(ALLOCATION).contracts
    assert after["allowances"] == [
        {"asset": USDC, "spender": contracts.permit2, "amount": "7"},
        {"asset": USDC, "spender": contracts.position_manager, "amount": "7", "expiration": 1234},
    ]
    closed = SimpleNamespace(owned=opening()[2].owned, baseline=(), outcomes=())
    assert report(closed)["position"] is None


def test_a_native_pool_position_is_stated_in_the_tokens_the_wallet_holds():
    market = swaps.native_market()
    request = stated("open-liquidity", tick_lower=-600, tick_upper=600)
    document = direct.binding(CONNECTOR).positions(None, market.block, market, WALLET, request)
    config = swaps.configuration(document, market)
    target = config.target(ALLOCATION)
    # The key keeps the native coin; amount0 is of the wrapped token held in its place.
    assert (str(target.pool.currency0), target.native_index) == (NATIVE, 0)
    assert [str(asset) for asset in target.assets] == [WETH, USDC]
    assert str(config.allocations[0].capital.asset) == WETH
    owned = swaps.created(config).owned[0]
    assert (owned.inventory0.amount, owned.inventory1.amount) == (AMOUNT0, AMOUNT1)


class Holding(family.Observed):
    """A gateway double that reads the chain as the ownership it is asked about names it:
    it answers each read with an observation of that ownership."""

    def __init__(self, build, store):
        self.build, self.store = build, store

    def observe(self):
        return (self.build(self.store.load().owned[0]),)

    def verify_snapshot(self, observation):
        return self.build(observation.owned)

    def snapshot(self, allocation, block, observation):
        return self.build(observation.owned)


def desk_over(tmp_path, config, build):
    desk = family.SwapDesk(tmp_path, config, build)
    desk.gateway = desk.service.backend = Holding(build, desk.store)
    return desk


NOTHING_TO_REVOKE = (
    "nothing to revoke: no approval of a pool token to Permit2 holds an amount, and no "
    "Permit2 allowance to the pool's router or position manager holds an amount or has "
    "yet to expire"
)


def revoking_desk(tmp_path, **granted):
    market, config, _, _ = revoking()
    return desk_over(tmp_path, config, lambda owned: observed(config, owned, market, **granted))


@pytest.mark.parametrize("execute", [False, True])
@pytest.mark.parametrize("expired", [False, True])
def test_a_revocation_with_nothing_to_clear_completes_without_a_step(
    tmp_path, monkeypatch, execute, expired
):
    # Nothing at all, or only Permit2 allowances that hold no amount and have expired.
    now = swaps.resolved().block.timestamp
    lapsed = {"permits": ((0, now), (0, 0)), "routed": ((0, 0), (0, now - 1))}
    desk = revoking_desk(tmp_path, **(lapsed if expired else {}))
    result = family.performed(monkeypatch, desk, stated("revoke-exchange"), execute=execute)
    assert result == {
        "action": "revoke-exchange",
        "executed": False,
        "completed": True,
        "position_before": direct.binding(CONNECTOR).position(desk.store.load()),
        "note": NOTHING_TO_REVOKE,
    }
    # The Permit2 note is for approvals the command will zero, and there are none.
    assert result["position_before"]["allowances"] == []
    assert "permit2_unexpired" not in result["position_before"]
    assert family.untouched(desk)


@pytest.mark.parametrize(
    "granted",
    [{"tokens": (0, 1)}, {"permits": ((0, 2**47), (0, 0))}],
    ids=["approval_to_permit2", "unexpired_empty_permit2_allowance"],
)
@pytest.mark.parametrize("execute", [False, True])
def test_a_revocation_of_what_the_wallet_left_is_still_admitted_and_planned(
    tmp_path, monkeypatch, execute, granted
):
    desk = revoking_desk(tmp_path, **granted)
    with pytest.raises(family.Planned):
        family.performed(monkeypatch, desk, stated("revoke-exchange"), execute=execute)
    assert desk.store.load().decision.intent.kind == "revoke_exchange"


def test_the_gateway_admits_an_open_and_a_collection_of_an_adopted_position(tmp_path):
    market, config, _, _ = opening()
    desk = desk_over(tmp_path / "open", config, lambda owned: observed(config, owned, market))
    record = desk.runtime().submit(
        lambda state, seen: liquidity_direct.intent(state.config, seen, stated("open-liquidity"))
    )
    assert (record.intent.kind, desk.store.load().decision) == ("open_liquidity", record)

    adopted_config = config_for(market, "collect-liquidity-fees")

    def holding(owned):
        return observed(
            adopted_config, owned, market, position_liquidity=900, position_growth=GROWTH
        )

    desk = desk_over(tmp_path / "collect", adopted_config, holding)
    record = desk.runtime().submit(
        lambda state, seen: liquidity_direct.intent(
            state.config, seen, stated("collect-liquidity-fees")
        )
    )
    held = desk.store.load()
    assert (record.intent.kind, held.owned[0].position.nft) == (
        "collect_liquidity_fees",
        nft(market),
    )
    assert held.owned[0].position.fee_growth == GROWTH and held.owned[0].adopts is None


KEY = {
    "--connector": CONNECTOR,
    "--chain": "eip155:1",
    "--currency0": USDC,
    "--currency1": WETH,
    "--fee": "500",
    "--tick-spacing": "10",
}
ACTING = {
    "--wallet": "wallet",
    "--env-file": ".env",
    "--max-gas-price-wei": "7",
    "--max-transaction-fee": "9",
}
OPEN = {
    "--tick-lower": str(LOWER),
    "--tick-upper": str(UPPER),
    "--amount0": str(AMOUNT0),
    "--amount1": str(AMOUNT1),
    "--slippage-bps": "50",
}


def parse(command, flags, *extra, without=()):
    words = [part for name, value in flags.items() if name not in without for part in (name, value)]
    return parse_validated(build_parser(), ["ax", command, *words, *extra])


def test_the_commands_name_the_pool_by_its_key_and_the_position_by_its_token_id(capsys):
    args = parse("open-liquidity", {**KEY, **OPEN, **ACTING})
    assert ax_actions.market_request(args) == swaps.selection()
    assert ax_actions.action_request(args) == stated("open-liquidity")
    for command in ("collect-liquidity-fees", "close-liquidity"):
        bound = {"--slippage-bps": "50"} if command == "close-liquidity" else {}
        args = parse(command, {**KEY, **bound, **ACTING, "--token-id": str(TOKEN)})
        assert ax_actions.action_request(args) == stated(command)
    with pytest.raises(SystemExit):
        parse("open-liquidity", {**KEY, **OPEN, **ACTING}, "--pool", "0x" + "ab" * 20)
    assert "uniswap_v4 names its pool with --currency0" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        parse("open-liquidity", {**KEY, **OPEN, **ACTING}, without=("--fee",))
    assert "missing --fee" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        parse("open-liquidity", {**KEY, **OPEN, **ACTING, "--connector": "uniswap_v3"})
    assert (
        "uniswap_v3 names its pool with --pool; it takes no --currency0" in capsys.readouterr().err
    )
    for unserved in ("increase-liquidity", "decrease-liquidity"):
        with pytest.raises(SystemExit):
            parse(unserved, {**KEY, **ACTING, "--token-id": str(TOKEN)})
        assert "invalid choice: 'uniswap_v4'" in capsys.readouterr().err
    # A revocation names the pool and nothing of a position.
    assert ax_actions.action_request(parse("revoke-exchange", {**KEY, **ACTING})) == stated(
        "revoke-exchange"
    )
    with pytest.raises(SystemExit):
        parse("revoke-exchange", {**KEY, **ACTING, "--token-id": str(TOKEN)})
    assert "unrecognized arguments: --token-id" in capsys.readouterr().err


READ = {**KEY, "--token-id": str(TOKEN), "--env-file": ".env"}


def test_the_position_read_names_a_uniswap_v4_position_by_key_and_token_id(capsys, monkeypatch):
    for name in ("ALMANAK_AX_GATEWAY_URL", "ALMANAK_AX_GATEWAY_AUTH_FILE"):
        monkeypatch.delenv(name, raising=False)
    args = parse("liquidity-position", READ)
    assert (args.product, args.block) == ("ax-liquidity-position", "latest")
    request = ax.parse_request(args)
    assert isinstance(request, PositionRequest) and request.token_id == TOKEN
    assert request.selection() == swaps.selection()
    hooked = ax.parse_request(parse("liquidity-position", READ, "--hooks", swaps.UNREVIEWED_HOOK))
    assert hooked.hooks == swaps.UNREVIEWED_HOOK
    with pytest.raises(SystemExit):
        parse("liquidity-position", READ, "--pool", "0x" + "ab" * 20)
    assert "uniswap_v4 takes no --pool for this request" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        parse("liquidity-position", READ, without=("--tick-spacing",))
    assert "must be given together" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        parse("liquidity-position", {**READ, "--connector": "uniswap_v3"})
    refused = "uniswap_v3 takes no --currency0, --currency1, --fee, --tick-spacing for this"
    assert refused in capsys.readouterr().err


def test_the_position_read_reports_principal_and_the_fees_a_collection_would_pay(monkeypatch):
    market = swaps.resolved()
    liquidity, current = 10**12, (2**128 * 3, 2**128 * 5)
    monkeypatch.setattr(
        "almanak.connectors.uniswap_v4.resolution.resolve_market", lambda *a: market
    )
    monkeypatch.setattr(
        "almanak.connectors.uniswap_v4.pool.read_pool",
        lambda reader, pool, block: (
            observed(config_for(market, "open-liquidity"), opening()[2].owned[0], market).pool
        ),
    )
    monkeypatch.setattr(reads, "fee_growth", lambda *a: current)
    monkeypatch.setattr(reads, "position_growth", lambda *a: (liquidity, (2**128, 2**128)))
    request = PositionRequest.model_validate_json(
        json.dumps({"chain": "eip155:1", **swaps.KEY, "token_id": TOKEN})
    )
    reader = Manager(market, liquidity=liquidity, owner="0x" + "77" * 20)
    reader.chain = market.block.chain
    report = position_request.read_liquidity_position(reader, request, market.block)
    assert (report["product"], report["owner"]) == ("liquidity_position", "0x" + "77" * 20)
    assert report["position"] == {
        "nft": str(nft(market)),
        "token_id": str(TOKEN),
        "range": {"lower": LOWER, "upper": UPPER},
        "liquidity": str(liquidity),
    }
    principal = principal_of(liquidity, 2**96, sqrt_at_tick(LOWER), sqrt_at_tick(UPPER))
    assert [int(item["amount"]) for item in report["principal"]] == list(principal)
    # Growth of 2 and 4 per unit of liquidity since the position's checkpoint.
    assert [int(item["amount"]) for item in report["owed"]] == [2 * liquidity, 4 * liquidity]
    assert (report["pool"]["in_range"], report["support"]) == (True, "verified")
    with pytest.raises(ValueError, match="request chain differs from the reader chain"):
        reader.chain = SimpleNamespace(chain_id=ChainId("eip155:10"))
        position_request.read_liquidity_position(reader, request, market.block)


class Transport:
    def __init__(self, reader, block):
        self.reader, self.block = reader, block

    def __enter__(self):
        self.reader.pin_block = lambda selector: self.block
        return self.reader

    def __exit__(self, *exc):
        return False


def missing_refusal(monkeypatch, *block):
    market = swaps.resolved()
    monkeypatch.setattr(
        "almanak.connectors.uniswap_v4.resolution.resolve_market", lambda *a: market
    )
    reader = Manager(market, owner=None)
    reader.chain = market.block.chain
    monkeypatch.setattr(
        ax, "observation_reader", lambda args, chain: Transport(reader, market.block)
    )
    with pytest.raises(NftNotHeld) as refused:
        ax.liquidity_position(parse("liquidity-position", READ, *block))
    return str(refused.value), market


def test_a_missing_v4_nft_read_at_finalized_names_the_block_and_how_to_read_the_head(monkeypatch):
    message, market = missing_refusal(monkeypatch, "--block", "finalized")
    assert f"holds no NFT {TOKEN} at block {market.block.number}; " in message
    assert "'finalized' block, which can trail the head by minutes" in message
    assert message.endswith("a position just opened is read with --block latest")


@pytest.mark.parametrize("block", [(), ("--block", "latest"), ("--block", "25908472")])
def test_a_missing_v4_nft_read_at_the_head_or_a_number_gives_no_retry_hint(monkeypatch, block):
    message, market = missing_refusal(monkeypatch, *block)
    assert message.endswith(f"holds no NFT {TOKEN} at block {market.block.number}")
    assert "finalized" not in message and "--block" not in message


def test_the_v4_position_read_names_the_selector_that_chose_its_block(monkeypatch):
    market = swaps.resolved()
    reader = SimpleNamespace(chain=market.block.chain)
    monkeypatch.setattr(
        ax, "observation_reader", lambda args, chain: Transport(reader, market.block)
    )
    monkeypatch.setattr(
        position_request, "read_liquidity_position", lambda *read: {"product": "liquidity_position"}
    )
    for block, selector in (((), "latest"), (("--block", "finalized"), "finalized")):
        stated = read_at(monkeypatch, selector, market.block)
        assert ax.liquidity_position(parse("liquidity-position", READ, *block)) == {
            "product": "liquidity_position",
            "read_at": stated,
        }
