"""The costly write check refuses to start unless every gate holds.

Offline and free: the command runner is a fake, so nothing here contacts an
endpoint, opens a keystore or signs. No test in the repository runs the write
check for real.
"""

import json
import os
import signal
import sys
import threading
import time
from pathlib import Path

import pytest

from almanak.caip import ChainId
from almanak.cli_arguments import build_parser, parse_validated
from almanak.gateway.providers import PUBLIC_RPC
from scripts.live_qa import __main__ as entry
from scripts.live_qa import cli, writes

SPEND = {writes.SPEND_ENV: "1"}
POSITION_EMPTY = {"supplied_shares": "0", "debt_shares": "0"}
POSITION_HELD = {"supplied_shares": "99", "debt_shares": "0"}
# The phrase of a request alone: what any caller can write before seeing a preview.
REQUEST_ONLY_PHRASE = "supply 100000 ethereum-usdc and withdraw"


@pytest.fixture
def wallet(tmp_path):
    """A wallet directory as the gates see it: wallet.json and the password file it names.

    The gates read the path from wallet.json and check the file exists; nothing opens it.
    """
    directory = tmp_path / "wallet"
    directory.mkdir()
    password = directory / "keystore-password"
    password.write_text("not a real password")
    (directory / "wallet.json").write_text(json.dumps({"password_file": str(password)}))
    return directory


def request_for(wallet, **changes):
    fields = {
        "market": "ethereum-usdc",
        "amount": 100_000,
        "wallet": wallet,
        "max_gas_price_wei": 20 * writes.GWEI,
        "max_transaction_fee": 10**16,
        "public_rpc": "publicnode",
    }
    return writes.WriteRequest(**{**fields, **changes})


def never(arguments, timeout=None):
    pytest.fail(f"a refused write check ran a command: {arguments}")


def outcome(operation):
    return {"operation": operation, "success": True, "transaction": "0x" + operation.encode().hex()}


def preview(position=POSITION_EMPTY, nonce=7, gas_price=2 * 10**9):
    first_step = {
        "operation": {"kind": "supply", "amount": {"amount": "100000"}},
        "to": "0x94e7a5dcbe816e498b89ab752661904e2f56c485",
        "nonce": nonce,
        "gas": 210_000,
        "gas_price": gas_price,
    }
    return {
        "action": "x",
        "executed": False,
        "position_before": position,
        "first_step": first_step,
    }


# The phrase the default supply preview prints, as a person would copy it from it.
PHRASE = f"{REQUEST_ONLY_PHRASE} {writes.preview_digest(preview())}"


def executed(operations, position, completed=True):
    document = preview()
    document.update(
        executed=True,
        completed=completed,
        outcomes=[outcome(operation) for operation in operations],
        position_after=position,
    )
    return document


class FakeAlmanak:
    """Answers `ax supply` and `ax withdraw` from a script, recording every command."""

    def __init__(self, **answers):
        self.answers = answers
        self.commands = []
        self.timeouts = []

    def __call__(self, arguments, timeout=cli.READ_TIMEOUT_SECONDS):
        self.commands.append(tuple(arguments))
        self.timeouts.append(timeout)
        key = arguments[1] + ("_execute" if "--execute" in arguments else "_preview")
        answer = self.answers.get(key)
        if answer is None:
            stderr = json.dumps({"error": "refused", "message": "refused during planning"})
            return cli.Invocation(tuple(arguments), 1, "", stderr)
        exit_code = 0 if answer.get("completed", True) else 1
        return cli.Invocation(tuple(arguments), exit_code, json.dumps(answer), "")

    @property
    def sent(self):
        return [command[1] for command in self.commands if "--execute" in command]


def round_trip(**changes):
    answers = {
        "supply_preview": preview(),
        "supply_execute": executed(["approve", "supply"], POSITION_HELD),
        "withdraw_preview": preview(POSITION_HELD),
        "withdraw_execute": executed(["withdraw"], POSITION_EMPTY),
    }
    return FakeAlmanak(**{**answers, **changes})


def check(request, environment, run, tmp_path, ask=None):
    said = []
    # A new directory for every run, as the check itself requires.
    output = tmp_path / f"report-{len(list(tmp_path.iterdir()))}"
    code = writes.run_writes(request, environment, run, output, ask=ask, say=said.append)
    return code, "\n".join(said), output


# The gates


def test_it_refuses_without_the_spend_flag(wallet, tmp_path):
    for environment in ({}, {writes.SPEND_ENV: "0"}, {writes.SPEND_ENV: "true"}):
        code, said, output = check(request_for(wallet), environment, never, tmp_path)
        assert code == 2 and "ALMANAK_QA_SPEND_REAL_FUNDS=1 is required" in said
        assert not output.exists()


def test_it_refuses_without_a_wallet_the_operator_supplied(wallet, tmp_path):
    code, said, _ = check(request_for(None), SPEND, never, tmp_path)
    assert code == 2 and "--wallet is required" in said
    code, said, _ = check(request_for(tmp_path / "missing"), SPEND, never, tmp_path)
    assert code == 2 and "holds no wallet.json" in said


def test_without_a_terminal_it_refuses_a_wallet_that_would_ask_for_its_password(wallet, tmp_path):
    """`almanak ax` would ask for the password after the confirmation, with nobody to answer."""
    named = json.loads((wallet / "wallet.json").read_text())["password_file"]
    for record in ("{}", "not json", "[]", json.dumps({"password_file": named + ".gone"})):
        (wallet / "wallet.json").write_text(record)
        code, said, _ = check(request_for(wallet), SPEND, never, tmp_path)
        assert code == 2 and "must name an existing password file" in said, record
    # At a terminal the person can type it, so the same wallet is accepted.
    (wallet / "wallet.json").write_text("{}")
    almanak = round_trip()
    code, _, _ = check(request_for(wallet), SPEND, almanak, tmp_path, ask=lambda prompt: "")
    assert code == 0 and len(almanak.commands) == 1


def test_the_gates_never_open_the_password_file_or_a_keystore(wallet, monkeypatch):
    opened = []
    real_open = Path.open

    def recording(path, *args, **kwargs):
        opened.append(path.name)
        return real_open(path, *args, **kwargs)

    (wallet / "keystores.json").write_text("{}")
    monkeypatch.setattr(Path, "open", recording)
    assert writes.gates(request_for(wallet), SPEND, interactive=False) == []
    assert opened == ["wallet.json"]


def test_it_refuses_an_output_directory_that_already_holds_a_report(wallet, tmp_path):
    """An earlier report may hold the only record of the transactions a run sent."""
    earlier = tmp_path / "earlier"
    earlier.mkdir()
    (earlier / "summary.md").write_text("transactions")
    said = []
    code = writes.run_writes(request_for(wallet), SPEND, never, earlier, say=said.append)
    assert code == 2 and "is not empty; use a new output directory" in said[0]
    assert (earlier / "summary.md").read_text() == "transactions"
    assert writes.output_gates(tmp_path / "missing") == []


def test_it_refuses_an_output_it_could_not_write_a_report_into(wallet, tmp_path):
    """Found before the first command, not after the transactions were sent."""
    said = []
    regular = tmp_path / "report.md"
    regular.write_text("")
    code = writes.run_writes(request_for(wallet), SPEND, never, regular, say=said.append)
    assert code == 2 and "is not a directory" in said[0] and regular.read_text() == ""
    # A path that passes the gates but cannot be made is refused as well.
    beneath = regular / "nested"
    code = writes.run_writes(request_for(wallet), SPEND, never, beneath, say=said.append)
    assert code == 2 and "cannot be created" in said[-1]


def test_the_report_directory_exists_before_the_first_command(wallet, tmp_path):
    output = tmp_path / "new" / "report"
    seen = []

    def run(arguments, timeout=None):
        seen.append(output.is_dir())
        return round_trip()(arguments, timeout)

    assert writes.run_writes(request_for(wallet), SPEND, run, output, say=lambda text: None) == 0
    assert seen == [True] and (output / writes.RUN_MARKER).is_file()


def test_of_two_runs_that_found_the_directory_empty_only_one_proceeds(wallet, tmp_path):
    """The emptiness gate cannot see a run that passed it a moment earlier; the marker can."""
    output = tmp_path / "report"
    output.mkdir()
    gates = writes.gates

    def raced(*arguments, **options):
        refusals = gates(*arguments, **options)
        # The other run claims the directory after this one found it empty.
        assert writes.reserve_output(output) is None
        return refusals

    said = []
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(writes, "gates", raced)
        code = writes.run_writes(request_for(wallet), SPEND, never, output, say=said.append)
    assert code == 2 and "is claimed by another run" in said[-1]
    assert sorted(path.name for path in output.iterdir()) == [writes.RUN_MARKER]


@pytest.mark.parametrize(
    ("field", "option"),
    [
        ("max_gas_price_wei", "--max-gas-price-wei"),
        ("max_transaction_fee", "--max-transaction-fee"),
    ],
)
def test_it_refuses_without_each_fee_ceiling(wallet, tmp_path, field, option):
    code, said, _ = check(request_for(wallet, **{field: None}), SPEND, never, tmp_path)
    assert code == 2 and f"{option} is required" in said
    for value in (0, 10**30):
        code, said, _ = check(request_for(wallet, **{field: value}), SPEND, never, tmp_path)
        assert code == 2 and f"{option} must be above 0 and at most" in said


@pytest.mark.parametrize("name", writes.CI_ENV)
@pytest.mark.parametrize("value", ["true", "1", "false", ""])
def test_it_refuses_in_ci_whatever_else_is_set(wallet, tmp_path, name, value):
    """Set to anything, an empty value included: the gate fails closed."""
    code, said, _ = check(request_for(wallet), {**SPEND, name: value}, never, tmp_path)
    assert code == 2 and f"{name} is set: the write check never runs in CI" in said


def test_it_refuses_anything_but_a_tiny_amount_in_a_reviewed_market(wallet, tmp_path):
    for changes, reason in (
        ({"market": None}, "--market is required"),
        ({"market": "ethereum-dai"}, "--market is required"),
        ({"amount": None}, "--amount is required in base units; suggested 100000"),
        ({"amount": 0}, "tiny amounts only"),
        ({"amount": 1_000_001}, "at most 1000000 base units of USDC"),
    ):
        code, said, _ = check(request_for(wallet, **changes), SPEND, never, tmp_path)
        assert code == 2 and reason in said, changes


def test_it_refuses_without_exactly_one_named_transport(wallet, tmp_path):
    for changes in ({"public_rpc": None}, {"env_file": Path(".env")}):
        code, said, _ = check(request_for(wallet, **changes), SPEND, never, tmp_path)
        assert code == 2 and "exactly one of --public-rpc and --env-file" in said


def test_it_refuses_a_public_endpoint_that_does_not_serve_the_markets_chain(wallet, tmp_path):
    """Named before any command, with the endpoints that do serve the chain."""
    request = request_for(wallet, market="avalanche-usdc", public_rpc="drpc")
    code, said, _ = check(request, SPEND, never, tmp_path)
    assert code == 2 and "--public-rpc drpc does not serve eip155:43114" in said
    assert "choose from publicnode" in said
    for market in writes.MARKETS.values():
        assert any(market.chain in chains for chains in PUBLIC_RPC.values())
        assert market.spoke == market.spoke.lower() and len(market.spoke) == 42


def test_every_unmet_gate_is_named_at_once_and_none_touches_the_network(tmp_path):
    refusals = writes.gates(writes.WriteRequest(), {"CI": "true"})
    assert len(refusals) == 7
    code, said, output = check(writes.WriteRequest(execute=True), {}, never, tmp_path)
    assert code == 2 and said.startswith("The write check refuses to start:")
    assert not output.exists()


def test_the_entry_point_refuses_before_running_anything(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv(writes.SPEND_ENV, raising=False)
    monkeypatch.setattr(cli, "runner", lambda command, cwd: never)
    output = tmp_path / "report"
    code = entry.main(["writes", "--output", str(output), "--execute"])
    assert code == 2 and not output.exists()
    stderr = capsys.readouterr().err
    for reason in ("ALMANAK_QA_SPEND_REAL_FUNDS=1", "--wallet", "--max-gas-price-wei"):
        assert reason in stderr


def test_a_market_carries_a_validated_chain_and_its_fee_limit_is_found_by_it():
    for market in writes.MARKETS.values():
        assert isinstance(market.chain, ChainId) and market.chain in writes.FEE_LIMITS
    assert all(isinstance(chain, ChainId) for chain in writes.FEE_LIMITS)
    with pytest.raises(ValueError):
        ChainId("ethereum")


def test_the_limits_keep_every_market_tiny():
    for name, market in writes.MARKETS.items():
        assert 0 < market.suggested <= market.maximum, name
        # At most one whole stablecoin, or a thousandth of a wrapped ETH, a tenth of an AVAX.
        whole = market.maximum / 10**market.decimals
        assert whole <= {"USDC": 1, "WETH": 0.001, "WAVAX": 0.1}[market.symbol], name
        assert market.chain in writes.FEE_LIMITS


# The flow, once every gate holds


def test_without_execute_it_only_previews_and_signs_nothing(wallet, tmp_path):
    almanak = round_trip()
    code, said, output = check(request_for(wallet), SPEND, almanak, tmp_path)
    assert code == 0 and almanak.sent == [] and len(almanak.commands) == 1
    assert "THIS SPENDS REAL FUNDS ON MAINNET" in said
    assert f'--execute --confirm "{PHRASE}"' in said and "nothing was signed" in said
    # The phrase cannot be written from the request: it ends with the preview's digest.
    assert PHRASE != REQUEST_ONLY_PHRASE and len(PHRASE.rsplit(" ", 1)[1]) == 8
    assert json.loads((output / "writes.json").read_text())["verdict"] == "preview only"


def test_execute_without_the_confirmation_signs_nothing(wallet, tmp_path):
    for changes, ask in (
        ({}, None),
        ({"confirm": "yes"}, None),
        ({}, lambda prompt: "y"),
        ({"confirm": REQUEST_ONLY_PHRASE}, None),
        ({}, lambda prompt: REQUEST_ONLY_PHRASE),
    ):
        almanak = round_trip()
        request = request_for(wallet, execute=True, **changes)
        code, said, _ = check(request, SPEND, almanak, tmp_path, ask=ask)
        assert code == 2 and almanak.sent == [] and "Not confirmed" in said


def test_a_confirmed_round_trip_previews_supplies_and_withdraws_in_order(wallet, tmp_path):
    almanak = round_trip()
    request = request_for(wallet, execute=True, confirm=PHRASE)
    code, said, output = check(request, SPEND, almanak, tmp_path)
    assert code == 0 and "round trip completed" in said
    steps = [(command[1], "--execute" in command) for command in almanak.commands]
    assert steps == [("supply", False), ("supply", True), ("withdraw", False), ("withdraw", True)]
    # A preview is bounded; an executing command has no time limit.
    assert almanak.timeouts == [cli.READ_TIMEOUT_SECONDS, None, cli.READ_TIMEOUT_SECONDS, None]
    summary = (output / "summary.md").read_text()
    for operation in ("approve", "supply", "withdraw"):
        assert f"{operation} 0x{operation.encode().hex()} (succeeded)" in summary


def test_a_phrase_known_from_the_request_alone_signs_nothing(wallet, tmp_path):
    """Without the preview's digest, `--confirm` in the first invocation is refused."""
    almanak = round_trip()
    request = request_for(wallet, execute=True, confirm=REQUEST_ONLY_PHRASE)
    code, said, output = check(request, SPEND, almanak, tmp_path)
    assert code == 2 and almanak.sent == [] and "Not confirmed" in said
    assert len(almanak.commands) == 1
    # The refusal follows the preview it printed, and names that preview's phrase.
    assert f'"{PHRASE}"' in said and '"first_step"' in said
    assert json.loads((output / "writes.json").read_text())["verdict"].startswith("not confirmed")


def test_a_phrase_from_a_preview_that_moved_signs_nothing(wallet, tmp_path):
    """The operator read one preview; a run whose preview plans otherwise needs a new look."""
    request = request_for(wallet, execute=True, confirm=PHRASE)
    # Another transaction moved the nonce; the position reads otherwise, still empty.
    for moved in (preview(nonce=8), preview(POSITION_EMPTY | {"collateral": False})):
        almanak = round_trip(supply_preview=moved)
        code, said, _ = check(request, SPEND, almanak, tmp_path)
        assert code == 2 and almanak.sent == [] and "Not confirmed" in said, moved
        assert writes.confirmation_phrase(request, moved) in said
    # Gas moves every block; a preview that differs only in its gas price still matches.
    almanak = round_trip(supply_preview=preview(gas_price=9 * 10**9))
    code, _, _ = check(request, SPEND, almanak, tmp_path)
    assert code == 0 and almanak.sent == ["supply", "withdraw"]


def test_the_phrase_a_preview_only_run_prints_confirms_the_next_run(wallet, tmp_path):
    """The two-step flow: preview, read, then execute with the phrase printed."""
    code, said, _ = check(request_for(wallet), SPEND, round_trip(), tmp_path)
    assert code == 0
    printed = said.split('--execute --confirm "', 1)[1].split('"', 1)[0]
    almanak = round_trip()
    request = request_for(wallet, execute=True, confirm=printed)
    code, _, _ = check(request, SPEND, almanak, tmp_path)
    assert code == 0 and almanak.sent == ["supply", "withdraw"]


def test_a_typed_confirmation_at_a_terminal_is_accepted(wallet, tmp_path):
    prompts = []

    def ask(prompt):
        prompts.append(prompt)
        return PHRASE

    almanak = round_trip()
    code, _, _ = check(request_for(wallet, execute=True), SPEND, almanak, tmp_path, ask=ask)
    assert code == 0 and almanak.sent == ["supply", "withdraw"] and PHRASE in prompts[0]


def test_a_wallet_that_already_holds_a_position_is_refused(wallet, tmp_path):
    almanak = round_trip(supply_preview=preview(POSITION_HELD))
    request = request_for(wallet, execute=True, confirm=PHRASE)
    code, said, _ = check(request, SPEND, almanak, tmp_path)
    assert code == 1 and almanak.sent == [] and "already holds a position" in said


def test_a_position_that_appeared_after_the_preview_is_never_withdrawn(wallet, tmp_path):
    """The supply adopts what the wallet holds when it runs; the withdrawal takes it all."""
    adopted = executed(["approve", "supply"], POSITION_HELD)
    adopted["position_before"] = POSITION_HELD
    almanak = round_trip(supply_execute=adopted)
    request = request_for(wallet, execute=True, confirm=PHRASE)
    code, said, _ = check(request, SPEND, almanak, tmp_path)
    assert code == 1 and almanak.sent == ["supply"] and len(almanak.commands) == 2
    assert "position changed between the preview and the supply" in said
    assert "THE SUPPLIED AMOUNT IS STILL IN THE MARKET" in said


def test_missing_shares_before_the_supply_are_not_read_as_a_change(wallet, tmp_path):
    """A report without shares is no measured position: neither empty nor changed."""
    request = request_for(wallet, execute=True, confirm=PHRASE)
    for position_before in (None, {}, {"supplied_shares": "0"}, {"debt_shares": "0"}):
        supplied = executed(["approve", "supply"], POSITION_HELD)
        supplied["position_before"] = position_before
        almanak = round_trip(supply_execute=supplied)
        code, said, output = check(request, SPEND, almanak, tmp_path)
        assert code == 1 and almanak.sent == ["supply"] and len(almanak.commands) == 2
        verdict = json.loads((output / "writes.json").read_text())["verdict"]
        assert "could not compare" in verdict and "lacks its shares" in verdict
        assert "THE SUPPLIED AMOUNT MAY STILL BE IN THE MARKET" in verdict
        assert "almanak ax lending-position" in verdict
        assert "changed" not in verdict and "IS STILL IN THE MARKET" not in verdict, verdict
    # One share field other than zero is a position, whatever the other reports.
    for position_before in ({"supplied_shares": "5"}, {"supplied_shares": "0", "debt_shares": "3"}):
        supplied = executed(["approve", "supply"], POSITION_HELD)
        supplied["position_before"] = position_before
        almanak = round_trip(supply_execute=supplied)
        code, said, _ = check(request, SPEND, almanak, tmp_path)
        assert code == 1 and almanak.sent == ["supply"]
        assert "position changed between the preview and the supply" in said


def test_missing_shares_in_the_preview_are_not_read_as_a_held_position(wallet, tmp_path):
    request = request_for(wallet, execute=True, confirm=PHRASE)
    for position_before in (None, {}, {"supplied_shares": "0"}):
        almanak = round_trip(supply_preview=preview(position_before))
        code, said, _ = check(request, SPEND, almanak, tmp_path)
        assert code == 1 and almanak.sent == [] and "Nothing was signed" in said
        assert "could not tell whether the wallet already holds" in said
        assert "use a wallet with none" not in said


def test_missing_shares_after_the_withdrawal_are_not_read_as_a_position(wallet, tmp_path):
    request = request_for(wallet, execute=True, confirm=PHRASE)
    for position_after, named in (
        ({}, "could not confirm the position is empty"),
        (None, "could not confirm the position is empty"),
        ({"supplied_shares": "1", "debt_shares": "0"}, "the position is not empty"),
    ):
        almanak = round_trip(withdraw_execute=executed(["withdraw"], position_after))
        code, said, _ = check(request, SPEND, almanak, tmp_path)
        assert code == 1 and almanak.sent == ["supply", "withdraw"] and named in said


def test_shares_that_reached_the_position_after_the_supply_are_never_withdrawn(wallet, tmp_path):
    """The full withdrawal takes what the wallet holds; the confirmation covered the supply."""
    request = request_for(wallet, execute=True, confirm=PHRASE)
    grown = {"supplied_shares": "150", "debt_shares": "0"}
    shrunk = {"supplied_shares": "50", "debt_shares": "0"}
    borrowed = {"supplied_shares": "99", "debt_shares": "7"}
    for before_withdrawal, named in (
        (grown, "supplied_shares 99 after the supply, 150 now"),
        (shrunk, "supplied_shares 99 after the supply, 50 now"),
        (borrowed, "debt_shares 0 after the supply, 7 now"),
        ({}, "could not compare"),
    ):
        almanak = round_trip(withdraw_preview=preview(before_withdrawal))
        code, said, output = check(request, SPEND, almanak, tmp_path)
        assert code == 1 and almanak.sent == ["supply"] and len(almanak.commands) == 3
        assert named in said and "THE SUPPLIED AMOUNT MAY STILL BE IN THE MARKET" in said
        assert "almanak ax lending-position" in said
        verdict = json.loads((output / "writes.json").read_text())["verdict"]
        assert named in verdict
        # An observed difference is reported as observed, in either direction: no claim
        # that the withdrawal would take more, or that the amount certainly remains.
        assert "more than" not in verdict and "IS STILL IN THE MARKET" not in verdict
    # A supply that reported no position after it is not taken to agree either, and the
    # missing shares are named as not compared, not as a change of the position.
    supplied = executed(["approve", "supply"], None)
    almanak = round_trip(supply_execute=supplied)
    code, said, _ = check(request, SPEND, almanak, tmp_path)
    assert code == 1 and almanak.sent == ["supply"] and "lacks its shares" in said
    assert "could not compare" in said and "differs" not in said


def interrupting(almanak, at):
    """A runner that raises KeyboardInterrupt instead of answering the command `at`."""

    def run(arguments, timeout=cli.READ_TIMEOUT_SECONDS):
        key = arguments[1] + ("_execute" if "--execute" in arguments else "_preview")
        if key == at:
            raise KeyboardInterrupt
        return almanak(arguments, timeout)

    return run


def test_an_interrupted_run_keeps_the_steps_it_had_sent_in_its_report(wallet, tmp_path):
    """Ctrl-C during the withdrawal must not leave only the run marker behind."""
    request = request_for(wallet, execute=True, confirm=PHRASE)
    output = tmp_path / "report"
    said = []
    run = interrupting(round_trip(), "withdraw_execute")
    with pytest.raises(KeyboardInterrupt):
        writes.run_writes(request, SPEND, run, output, say=said.append)
    report = json.loads((output / "writes.json").read_text())
    assert [step["step"] for step in report["steps"]] == [
        "supply preview",
        "supply",
        "withdraw preview",
    ]
    assert report["verdict"].startswith("interrupted while running `ax withdraw")
    assert "--execute` (KeyboardInterrupt)" in report["verdict"]
    assert "THE SUPPLIED AMOUNT MAY STILL BE IN THE MARKET" in report["verdict"]
    summary = (output / "summary.md").read_text()
    assert "supply 0x" + b"supply".hex() + " (succeeded)" in summary
    assert "almanak ax recover" in said[-1]
    # Stopped before anything signed, the report says so.
    output = tmp_path / "early"
    with pytest.raises(KeyboardInterrupt):
        writes.run_writes(
            request, SPEND, interrupting(round_trip(), "supply_preview"), output, say=said.append
        )
    verdict = json.loads((output / "writes.json").read_text())["verdict"]
    assert verdict.endswith("(KeyboardInterrupt); nothing was signed")
    assert "- none sent" in (output / "summary.md").read_text()


def test_an_interrupted_supply_is_not_reported_as_nothing_sent(wallet, tmp_path):
    """The supply may have sent its transactions before Ctrl-C; no outcome came back."""
    request = request_for(wallet, execute=True, confirm=PHRASE)
    output = tmp_path / "report"
    run = interrupting(round_trip(), "supply_execute")
    with pytest.raises(KeyboardInterrupt):
        writes.run_writes(request, SPEND, run, output, say=[].append)
    summary = (output / "summary.md").read_text()
    assert "none sent" not in summary
    assert "--execute` was interrupted before it returned" in summary
    assert "whether it sent a transaction is not known" in summary
    assert "THE SUPPLIED AMOUNT MAY STILL BE IN THE MARKET" in summary


def test_an_executed_step_without_outcomes_is_not_reported_as_nothing_sent(wallet, tmp_path):
    """A supply that returned no outcomes may still have sent one; a preview signs nothing."""
    request = request_for(wallet, execute=True, confirm=PHRASE)
    silent = executed([], POSITION_EMPTY, completed=False)
    code, _, output = check(request, SPEND, round_trip(supply_execute=silent), tmp_path)
    summary = (output / "summary.md").read_text()
    assert code == 1 and "none sent" not in summary
    assert "no transaction outcomes recorded" in summary
    code, _, output = check(request_for(wallet), SPEND, round_trip(), tmp_path)
    summary = (output / "summary.md").read_text()
    assert code == 0 and "- none sent" in summary


def test_a_refused_preview_stops_before_the_confirmation(wallet, tmp_path):
    almanak = round_trip(supply_preview=None)
    request = request_for(wallet, execute=True, confirm=PHRASE)
    code, said, _ = check(request, SPEND, almanak, tmp_path, ask=pytest.fail)
    assert code == 1 and almanak.sent == [] and "preview was refused" in said


def test_a_supply_that_did_not_complete_is_never_followed_by_anything(wallet, tmp_path):
    partial = executed(["approve"], POSITION_EMPTY, completed=False)
    almanak = round_trip(supply_execute=partial)
    request = request_for(wallet, execute=True, confirm=PHRASE)
    code, said, output = check(request, SPEND, almanak, tmp_path)
    assert code == 1 and almanak.sent == ["supply"] and len(almanak.commands) == 2
    assert "Do not run this again" in said and "almanak ax recover" in said
    assert "approve" in (output / "summary.md").read_text()


def test_a_failed_withdrawal_says_the_funds_may_still_be_supplied(wallet, tmp_path):
    request = request_for(wallet, execute=True, confirm=PHRASE)
    for changes, reason in (
        ({"withdraw_preview": None}, "THE SUPPLIED AMOUNT IS STILL IN THE MARKET"),
        (
            {"withdraw_execute": executed([], POSITION_HELD, completed=False)},
            "Do not withdraw again yet",
        ),
        (
            {"withdraw_execute": executed(["withdraw"], POSITION_HELD)},
            "the position is not empty",
        ),
    ):
        code, said, _ = check(request, SPEND, round_trip(**changes), tmp_path)
        assert code == 1 and reason in said, changes


# The commands are the real CLI's


@pytest.mark.parametrize("market", sorted(writes.MARKETS))
@pytest.mark.parametrize("transport", [{"public_rpc": "publicnode"}, {"env_file": Path(".env")}])
def test_each_action_is_a_command_almanak_ax_accepts(wallet, market, transport):
    request = request_for(wallet, market=market, **{"public_rpc": None, **transport})
    for name in ("supply", "withdraw"):
        for execute in (False, True):
            arguments = writes.action(request, name, execute=execute)
            args = parse_validated(build_parser(), list(arguments))
            assert args.execute is execute and args.wallet == wallet
            assert args.max_gas_price_wei and args.max_transaction_fee
            assert (args.amount == 100_000) if name == "supply" else ("--amount" not in arguments)


def test_the_help_carries_the_warning_and_requires_nothing_by_itself(capsys):
    with pytest.raises(SystemExit) as stopped:
        entry.main(["writes", "--help"])
    assert stopped.value.code == 0
    assert "THIS SPENDS REAL FUNDS ON MAINNET" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        entry.main(["writes", "--output", "x", "--amount", "0.1"])
    assert writes.terminal_prompt() in (None, input)


# A real child process: what a stopping signal does to an executing command

# Stands in for `almanak ax`: answers a preview at once; an executing command traps
# SIGINT, SIGTERM and SIGHUP as `almanak ax` does, prints a `steps_sent` line after the
# signal arrives, and only then ends. It sleeps past `subprocess.run`'s quarter second
# grace first, so a runner that killed it would lose that line.
FAKE_AX = """
import json, os, signal, sys, time
from pathlib import Path

if "--execute" not in sys.argv:
    print(json.dumps(json.loads(os.environ["FAKE_AX_PREVIEW"])))
    sys.exit(0)
received = []
for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    signal.signal(number, lambda signum, frame: received.append(signum))
print(json.dumps({"event": "planning"}), file=sys.stderr, flush=True)
Path(os.environ["FAKE_AX_READY"]).write_text(str(os.getpid()))
deadline = time.monotonic() + 30
while not received and time.monotonic() < deadline:
    time.sleep(0.01)
time.sleep(0.6)
sent = {"operation": "approve", "success": True, "transaction": "0xa11"}
unresolved = {"operation": "supply", "transaction": "0x5b1"}
event = {"event": "steps_sent", "outcomes": [sent], "unresolved": unresolved}
print(json.dumps({**event, "signal": received[0] if received else None}), file=sys.stderr)
sys.exit(128 + received[0] if received else 3)
"""


@pytest.fixture
def fake_ax(tmp_path, monkeypatch):
    """A runner over the fake command, and a sender of a signal to this process once
    the executing command is waiting."""
    script = tmp_path / "fake_ax.py"
    script.write_text(FAKE_AX)
    ready = tmp_path / "ready"
    monkeypatch.setenv("FAKE_AX_READY", str(ready))
    monkeypatch.setenv("FAKE_AX_PREVIEW", json.dumps(preview()))

    def signal_when_ready(number):
        def send():
            deadline = time.monotonic() + 30
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            os.kill(os.getpid(), number)

        sender = threading.Thread(target=send, daemon=True)
        sender.start()
        return sender

    run = cli.runner((sys.executable, str(script)), tmp_path)
    return run, signal_when_ready


def test_ctrl_c_waits_for_an_executing_command_and_keeps_what_it_printed(fake_ax):
    """The child is sent SIGINT, not SIGKILL, and its `steps_sent` line is not lost."""
    run, signal_when_ready = fake_ax
    sender = signal_when_ready(signal.SIGINT)
    with pytest.raises(cli.CommandStopped) as stopped:
        run(("ax", "supply", "--execute"), None)
    sender.join()
    invocation = stopped.value.invocation
    assert isinstance(stopped.value.error, KeyboardInterrupt)
    assert invocation.stopped_by == "SIGINT"
    # Ended on its own after the signal, as `almanak ax` does; never killed (-9).
    assert invocation.exit_code == 128 + signal.SIGINT
    assert '"event": "planning"' in invocation.stderr
    sent = invocation.event("steps_sent")
    assert sent is not None and sent["signal"] == signal.SIGINT
    assert sent["outcomes"][0]["transaction"] == "0xa11"


def test_a_preview_keeps_its_time_limit(fake_ax):
    run, _ = fake_ax
    invocation = run(("ax", "supply"))
    assert invocation.exit_code == 0 and invocation.output() == preview()


@pytest.mark.parametrize(
    ("number", "error"),
    [
        (signal.SIGINT, KeyboardInterrupt),
        (signal.SIGTERM, cli.Terminated),
        (signal.SIGHUP, cli.Terminated),
    ],
)
def test_a_stopped_supply_is_in_the_report_with_its_sent_steps(
    wallet, tmp_path, fake_ax, number, error
):
    """Ctrl-C, SIGTERM or SIGHUP during the supply: the check signals the command, waits
    for it, and writes a report that keeps the hashes it printed."""
    run, signal_when_ready = fake_ax
    request = request_for(wallet, execute=True, confirm=PHRASE)
    output = tmp_path / "report"
    said = []
    previous = signal.getsignal(number)
    sender = signal_when_ready(number)
    with pytest.raises(error) as raised:
        writes.run_writes(request, SPEND, run, output, say=said.append)
    sender.join()
    if error is cli.Terminated:
        assert raised.value.code == 128 + number
    # The handlers are put back once the check ends.
    assert signal.getsignal(number) == previous
    report = json.loads((output / "writes.json").read_text())
    supply = report["steps"][-1]
    assert [step["step"] for step in report["steps"]] == ["supply preview", "supply"]
    assert supply["stopped_by"] == signal.Signals(number).name
    assert supply["exit_code"] == 128 + number
    assert '"event": "steps_sent"' in supply["stderr"]
    assert report["verdict"].startswith("interrupted while running `")
    assert "after signing began" in report["verdict"]
    summary = (output / "summary.md").read_text()
    assert "supply: approve 0xa11 (succeeded)" in summary
    assert "supply: supply 0x5b1 (signed, unresolved" in summary
    assert f"was stopped by {signal.Signals(number).name} and ended with exit" in summary
    assert "none sent" not in summary
