"""Gateway auth tokens are created atomically with 0600 permissions and O_NOFOLLOW."""

import os
import stat
from types import SimpleNamespace

import pytest

from almanak.backtest import cli as backtest_cli
from almanak.backtest import economic_prepare as aave_v4_prepare
from almanak.connectors.aave_v3 import economic_prepare as aave_v3_prepare
from almanak.connectors.composed import economic_prices
from almanak.connectors.compound_v3 import economic_prepare as compound_v3_prepare
from almanak.connectors.dex_economic_prepare import PreparationBinding
from almanak.connectors.morpho_blue import economic_prepare as morpho_blue_prepare
from almanak.connectors.sparklend import economic_prepare as sparklend_prepare
from almanak.connectors.uniswap_v4 import economic_prepare as uniswap_v4_prepare
from almanak.gateway.auth import read_token
from almanak.gateway.credentials import write_private

REQUIRED_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW


def record_opens(monkeypatch):
    opened = []
    real_open = os.open

    def spy(path, flags, mode=0o777, **kwargs):
        opened.append((str(path), flags, mode))
        return real_open(path, flags, mode, **kwargs)

    monkeypatch.setattr(os, "open", spy)
    return opened


def assert_atomic_token(token_path, opened):
    token_opens = [entry for entry in opened if entry[0].endswith("gateway-auth.token")]
    assert len(token_opens) == 1
    _, flags, mode = token_opens[0]
    assert flags & REQUIRED_FLAGS == REQUIRED_FLAGS
    assert mode == 0o600
    assert stat.S_IMODE(token_path.stat().st_mode) == 0o600
    assert len(read_token(token_path)) == 64


def test_write_private_refuses_symlinks_and_existing_files(tmp_path):
    target = tmp_path / "target"
    target.write_text("existing")
    link = tmp_path / "gateway-auth.token"
    link.symlink_to(target)
    with pytest.raises(OSError):
        write_private(link, "a" * 64)
    fresh = tmp_path / "fresh.token"
    write_private(fresh, "a" * 64)
    assert stat.S_IMODE(fresh.stat().st_mode) == 0o600
    with pytest.raises(FileExistsError):
        write_private(fresh, "b" * 64)


def test_write_private_preserves_owner_read_under_restrictive_umask(tmp_path):
    restricted = tmp_path / "umask.token"
    previous = os.umask(0o477)
    try:
        write_private(restricted, "c" * 64)
    finally:
        os.umask(previous)
    assert stat.S_IMODE(restricted.stat().st_mode) == 0o600
    assert read_token(restricted) == "c" * 64


def test_write_private_unlinks_new_file_when_fchmod_fails(tmp_path, monkeypatch):
    def fail_fchmod(_fd, _mode):
        raise PermissionError("simulated fchmod failure")

    monkeypatch.setattr(os, "fchmod", fail_fchmod)
    target = tmp_path / "cleanup.token"
    with pytest.raises(PermissionError, match="simulated fchmod failure"):
        write_private(target, "d" * 64)
    assert not target.exists()


def test_backtest_cli_provision_creates_token_atomically(tmp_path, monkeypatch):
    opened = record_opens(monkeypatch)
    monkeypatch.setattr(
        backtest_cli,
        "historical",
        lambda config: SimpleNamespace(contracts=lambda s, c: ()),
    )
    monkeypatch.setattr(backtest_cli, "gateway_authority", lambda s, cfg: {"ok": True})
    monkeypatch.setattr(backtest_cli, "GatewayConfig", lambda **kw: kw)
    settings = SimpleNamespace(history=())
    run_dir = tmp_path / "run"
    backtest_cli.provision(run_dir, settings, object())
    assert_atomic_token(run_dir / "gateway-auth.token", opened)
    with pytest.raises(FileExistsError):
        backtest_cli.provision(run_dir, settings, object())


def test_aave_v4_economic_prepare_provision_creates_token_atomically(tmp_path, monkeypatch):
    opened = record_opens(monkeypatch)
    monkeypatch.setattr(aave_v4_prepare, "acquisition_request", lambda *a: {"req": 1})
    monkeypatch.setattr(aave_v4_prepare, "gateway_authority", lambda s, cfg: {"ok": True})
    monkeypatch.setattr(aave_v4_prepare, "GatewayConfig", lambda **kw: kw)
    settings = SimpleNamespace(
        history=(),
        data=SimpleNamespace(vendors=(), prices=()),
        schedule=SimpleNamespace(start=0, deadline=1),
    )
    run_dir = tmp_path / "aave4"
    aave_v4_prepare.provision(run_dir, settings, ())
    assert_atomic_token(run_dir / "gateway-auth.token", opened)


@pytest.mark.parametrize(
    "module",
    [
        aave_v3_prepare,
        compound_v3_prepare,
        morpho_blue_prepare,
        sparklend_prepare,
    ],
)
def test_lending_economic_prepare_provision_creates_token_atomically(tmp_path, monkeypatch, module):
    opened = record_opens(monkeypatch)
    monkeypatch.setattr(module, "identity", lambda c, s: "digest-1")
    run_dir = tmp_path / module.__name__.replace(".", "_")
    run_dir.mkdir()
    module.provision(run_dir, object(), object())
    assert_atomic_token(run_dir / "gateway-auth.token", opened)


def test_uniswap_v4_economic_prepare_provision_creates_token_atomically(tmp_path, monkeypatch):
    opened = record_opens(monkeypatch)
    monkeypatch.setattr(uniswap_v4_prepare, "identity", lambda c, s: "digest-v4")
    monkeypatch.setattr(uniswap_v4_prepare, "contract_bindings", lambda s, c: ())
    monkeypatch.setattr(uniswap_v4_prepare, "gateway_config", lambda s, c: {"ok": True})
    run_dir = tmp_path / "v4"
    run_dir.mkdir()
    uniswap_v4_prepare.provision(run_dir, object(), object())
    assert_atomic_token(run_dir / "gateway-auth.token", opened)


def test_dex_economic_prepare_provision_creates_token_atomically(tmp_path, monkeypatch):
    opened = record_opens(monkeypatch)
    binding = PreparationBinding(
        data=SimpleNamespace(),
        collection=SimpleNamespace(),
        book_type=SimpleNamespace(identity=lambda c, s: "digest-dex"),
        parameters=lambda *a: None,
        validate_policy=lambda *a: None,
    )
    run_dir = tmp_path / "dex"
    run_dir.mkdir()
    binding.provision(run_dir, object(), object())
    assert_atomic_token(run_dir / "gateway-auth.token", opened)


def test_composed_economic_prices_creates_token_atomically(tmp_path, monkeypatch):
    opened = record_opens(monkeypatch)
    monkeypatch.setattr(economic_prices, "strategy_bindings", lambda s: (object(),))
    monkeypatch.setattr(
        "almanak.connectors.dex_economic_prepare.gateway_config", lambda s, c: {"ok": True}
    )

    class StopAfterToken(RuntimeError):
        pass

    def stop(*args, **kwargs):
        raise StopAfterToken()

    monkeypatch.setattr(economic_prices, "GatewayProcess", stop)
    with pytest.raises(StopAfterToken):
        economic_prices.prepare_prices(tmp_path, "digest", SimpleNamespace(history=()), None)
    assert_atomic_token(tmp_path / economic_prices.DIRECTORY / "gateway-auth.token", opened)
