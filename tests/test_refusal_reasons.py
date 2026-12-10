"""Policy refusals carry the values an author needs to choose workable limits."""

from types import SimpleNamespace

import pytest

from almanak.caip import AssetType, ChainId
from almanak.connectors.refusals import below_entry_minimum
from almanak.gateway import production_fees
from almanak.gateway.ethereum import DataError
from almanak.gateway.production_fees import validate_fee_limits
from almanak.models import AssetAmount, Block, Chain
from almanak.state import FeeQuote

ETH = AssetType("eip155:1/slip44:60")


def policy(**changes):
    values = {
        "asset": ETH,
        "max_gas_limit": 500_000,
        "max_gas_price_wei": 2_000_000_000,
        "max_transaction_fee": AssetAmount(asset=ETH, amount=10**15),
        "gas_limit_buffer_bps": 2000,
    }
    return SimpleNamespace(**{**values, **changes})


def refusal(call):
    with pytest.raises(DataError) as refused:
        call()
    return refused.value.kind, str(refused.value)


def test_gas_limit_refusal_names_the_buffered_estimate_and_the_limit():
    assert refusal(lambda: validate_fee_limits(policy(), 600_000, 10**9)) == (
        "gas_limit",
        "estimated gas exceeds the configured gas limit: 600000 gas including the 2000 bps "
        "gas_limit_buffer_bps, max_gas_limit is 500000",
    )


def test_gas_price_refusal_names_the_quote_and_the_ceiling():
    assert refusal(lambda: validate_fee_limits(policy(), 100_000, 3_000_000_000)) == (
        "gas_price",
        "market gas quote exceeds the configured price ceiling: quoted 3000000000 wei, "
        "max_gas_price_wei is 2000000000",
    )


def quote(**fields):
    chain = Chain(chain_id=ChainId("eip155:1"), environment="mainnet")
    block = Block(chain=chain, number=7, hash="0x" + "11" * 32, timestamp=1)
    return FeeQuote(block=block, **fields)


RETRY = "; the quote is from one block, so a retry quotes again"


def test_gas_price_refusal_with_its_quote_names_the_base_the_tip_and_the_retry():
    limits = policy(base_fee_multiplier_bps=20_000)
    # One high-tip block: twice a 10 gwei base fee plus a 520 gwei median tip.
    spike = quote(next_base_fee=10 * 10**9, priority_fee=520 * 10**9)
    assert refusal(lambda: validate_fee_limits(limits, 100_000, 540 * 10**9, 0, spike)) == (
        "gas_price",
        "market gas quote exceeds the configured price ceiling: quoted 540000000000 wei, "
        "max_gas_price_wei is 2000000000; the bid is the next block's base fee of "
        "10000000000 wei times 20000 bps base_fee_multiplier_bps plus a priority fee of "
        "520000000000 wei" + RETRY,
    )
    observed = quote(observed_base_fee=3 * 10**9, priority_fee=1)
    _, message = refusal(lambda: validate_fee_limits(limits, 100_000, 6 * 10**9 + 1, 0, observed))
    assert "the observed block's base fee of 3000000000 wei" in message
    assert "node's gas price" not in message and message.endswith(RETRY)


def test_gas_price_refusal_names_the_node_price_only_when_it_floored_the_bid():
    limits = policy(base_fee_multiplier_bps=12_500)
    floored = quote(next_base_fee=10**9, priority_fee=0, node_gas_price=4 * 10**9)
    _, message = refusal(lambda: validate_fee_limits(limits, 100_000, 4 * 10**9, 0, floored))
    assert message.endswith(
        "times 12500 bps base_fee_multiplier_bps plus a priority fee of 0 wei, raised to "
        "the node's gas price of 4000000000 wei because this chain's fee history reports "
        "no tips" + RETRY
    )
    # A retained node price below the bid did not set it, so it is not named.
    under = quote(next_base_fee=2 * 10**9, priority_fee=10**9, node_gas_price=10**9)
    _, message = refusal(lambda: validate_fee_limits(limits, 100_000, 35 * 10**8, 0, under))
    assert "node's gas price" not in message and message.endswith(RETRY)


def test_gas_price_refusal_names_no_parts_that_did_not_produce_the_price():
    # A replacement's raised price is not the quote's own bid.
    limits = policy(base_fee_multiplier_bps=20_000)
    other = quote(next_base_fee=10**9, priority_fee=1)
    assert refusal(lambda: validate_fee_limits(limits, 100_000, 3_000_000_000, 0, other)) == (
        "gas_price",
        "market gas quote exceeds the configured price ceiling: quoted 3000000000 wei, "
        "max_gas_price_wei is 2000000000",
    )


def test_budget_admission_carries_the_quote_into_the_price_refusal(monkeypatch):
    limits = policy(
        base_fee_multiplier_bps=20_000,
        exit_reserve=AssetAmount(asset=ETH, amount=5),
        total_budget=AssetAmount(asset=ETH, amount=10**15),
    )
    monkeypatch.setattr(
        production_fees, "execution_gas", lambda config: SimpleNamespace(policy=lambda a: limits)
    )
    monkeypatch.setattr(production_fees, "increases_exposure", lambda config, operation: True)
    binding = SimpleNamespace(profile=SimpleNamespace(submitter="payer"))
    operation = SimpleNamespace(account="main")
    earlier = SimpleNamespace(operation=operation, gas_paid=AssetAmount(asset=ETH, amount=7))
    state = SimpleNamespace(
        config=SimpleNamespace(accounts=SimpleNamespace(binding=lambda name: binding)),
        outcomes=(earlier,),
        pending=None,
    )
    balance = AssetAmount(asset=ETH, amount=10**15)
    spike = quote(next_base_fee=10**9, priority_fee=10**9)

    def admit(price, held=balance):
        production_fees.validate_budget(state, operation, held, 100_000, price, 0, spike)

    kind, message = refusal(lambda: admit(3 * 10**9))
    assert kind == "gas_price" and message.endswith("a priority fee of 1000000000 wei" + RETRY)
    # The production call site hands the quote it priced the step with to the check.
    from almanak.gateway import execution

    before = SimpleNamespace(native_balance=balance, block=None)
    fees = {"gas": 100_000, "gas_price": 3 * 10**9, "fee_quote": spike}
    assert refusal(
        lambda: execution.validate_quoted_budget(None, state, operation, before, fees, 0)
    ) == (kind, message)
    # Within the ceilings the quote changes nothing: the budget checks run as before.
    admit(10**9)
    short = AssetAmount(asset=ETH, amount=10**14)
    kind, message = refusal(lambda: admit(10**9, short))
    assert kind == "gas_budget" and "100000000000000 maximum fee + 5 exit_reserve" in message


def test_fee_ceiling_refusal_names_the_maximum_cost_and_the_ceiling():
    assert refusal(lambda: validate_fee_limits(policy(), 500_000, 2 * 10**9, 7)) == (
        "gas_fee_quote",
        "transaction maximum cost exceeds its fee ceiling: 500000 gas at 2000000000 wei "
        "plus 7 L1 data and operator fees costs up to 1000000000000007, max_transaction_fee "
        f"is 1000000000000000 {ETH} base units",
    )
    # Outside OP Stack networks there is no additional exposure to name.
    kind, message = refusal(
        lambda: validate_fee_limits(policy(max_gas_limit=600_000), 500_001, 2 * 10**9)
    )
    assert kind == "gas_fee_quote" and "L1 data" not in message


def test_entry_minimum_refusal_names_the_balance_and_the_minimum():
    error = below_entry_minimum(AssetAmount(asset=ETH, amount=10), 25)
    assert error.kind == "gas_budget"
    assert str(error) == (
        f"gas payer is below the configured entry minimum: it holds 10 {ETH}, "
        "minimum_native_balance is 25 (base units)"
    )
    assert "an unobserved balance" in str(below_entry_minimum(None, 25))
