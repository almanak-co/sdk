"""Focused coverage for `almanak.gateway.http_server` and its `service` re-exports."""

import json
import os
import secrets
import socket
import sqlite3
import threading
from types import SimpleNamespace

import httpx
import pytest
from pydantic import ValidationError

from almanak.gateway import http_server as transport
from almanak.gateway import service as gateway_service
from almanak.gateway.ethereum import DataError
from almanak.gateway.http_server import (
    MAX_REQUEST_BYTES,
    Listen,
    data_error_reply,
    http_server,
    inherited_listener,
    listen_address,
    loopback_server,
    refusal_reason,
    serve,
)
from almanak.models import Model
from almanak.state import mark_lease
from almanak.supervisor_process import loopback_listener


class Payload(Model):
    value: int = 1


def write_token(tmp_path):
    token = tmp_path / "gateway.token"
    token.write_text(secrets.token_hex(32))
    token.chmod(0o600)
    return token


def start_server(dispatch, token, *, request_type=Payload, fields=None):
    service = SimpleNamespace(request_type=request_type, dispatch=dispatch)
    server = http_server(service, token, 0, fields=fields)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    return server, thread


def stop_server(server, thread):
    server.shutdown()
    thread.join(timeout=5)
    server.server_close()


def test_service_reexports_all_http_server_symbols():
    for name in (
        "MAX_REQUEST_BYTES",
        "Listen",
        "listen_address",
        "inherited_listener",
        "loopback_server",
        "refusal_reason",
        "http_server",
        "data_error_reply",
        "serve",
    ):
        assert getattr(gateway_service, name) is getattr(transport, name)
    assert Listen == (int | socket.socket)


def test_listen_address_and_inherited_listener_validation():
    assert listen_address(SimpleNamespace(port=8545)) == 8545
    assert listen_address(SimpleNamespace(port=8545, listen_fd=None)) == 8545
    with loopback_listener() as listener:
        adopted = listen_address(SimpleNamespace(port=None, listen_fd=os.dup(listener.fileno())))
        try:
            assert adopted.getsockname() == listener.getsockname()
            assert not adopted.get_inheritable()
        finally:
            adopted.close()

    for kind, addr in ((socket.SOCK_STREAM, "0.0.0.0"), (socket.SOCK_DGRAM, "127.0.0.1")):
        sock = socket.socket(socket.AF_INET, kind)
        sock.bind((addr, 0))
        fd = sock.detach()
        with pytest.raises(ValueError, match="loopback TCP socket"):
            inherited_listener(fd)


def test_loopback_server_closes_on_activation_error(monkeypatch):
    with loopback_listener() as listener:
        adopted = inherited_listener(os.dup(listener.fileno()))

    def fail_activate(self):
        raise OSError("activate failed")

    monkeypatch.setattr(transport.ThreadingHTTPServer, "server_activate", fail_activate)
    with pytest.raises(OSError, match="activate failed"):
        loopback_server(adopted, transport.BaseHTTPRequestHandler)
    assert adopted.fileno() == -1


def test_refusal_reason_bounds_and_redacts():
    with pytest.raises(ValidationError) as exc_info:
        Payload.model_validate({"value": "not-an-int"})
    assert refusal_reason(exc_info.value) == "ValidationError: value"
    with pytest.raises(ValidationError) as root_err:
        Payload.model_validate("not-a-mapping")
    assert refusal_reason(root_err.value) == "ValidationError: body"
    assert refusal_reason(KeyError("secret-token")) == "KeyError: missing lookup key"
    long_reason = refusal_reason(ValueError("x" * 400))
    assert long_reason.startswith("ValueError: ") and len(long_reason) == 300


def test_data_error_reply_preserves_optional_fields():
    minimal = DataError("unavailable", "down")
    assert data_error_reply(minimal) == {"error": "unavailable", "message": "down"}

    detailed = DataError(
        "simulation_reverted",
        "reverted",
        code=-32000,
        transient=True,
        details={"reason": "slippage"},
    )
    detailed.reverted = True
    assert data_error_reply(detailed) == {
        "error": "simulation_reverted",
        "message": "reverted",
        "code": -32000,
        "transient": True,
        "reverted": True,
        "details": {"reason": "slippage"},
    }


def test_http_server_handles_success_and_all_error_categories(tmp_path, capsys):
    token = write_token(tmp_path)
    auth = {"Authorization": "Bearer " + token.read_text()}
    outcome: dict[str, object] = {"value": {"ok": True}}

    def dispatch(method, request):
        val = outcome["value"]
        if isinstance(val, Exception):
            raise val
        return val

    server, thread = start_server(dispatch, token)
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        # Plain dict, Model, and tuple[Model, ...] responses.
        assert httpx.post(f"{base}/state", headers=auth, json={"value": 2}, timeout=5).json() == {
            "result": {"ok": True}
        }
        outcome["value"] = Payload(value=7)
        assert httpx.post(f"{base}/state", headers=auth, json={}, timeout=5).json() == {
            "result": {"value": 7}
        }
        outcome["value"] = (Payload(value=3), Payload(value=4))
        assert httpx.post(f"{base}/state", headers=auth, json={}, timeout=5).json() == {
            "result": [{"value": 3}, {"value": 4}]
        }

        # Authentication failure.
        unauth = httpx.post(f"{base}/state", headers={"Authorization": "Bearer wrong"}, json={})
        assert unauth.status_code == 401

        # Unknown operation, invalid JSON/schema, ValueError, KeyError.
        assert httpx.post(f"{base}/unknown", headers=auth, json={}).status_code == 400
        assert httpx.post(f"{base}/state", headers=auth, json={"value": "bad"}).status_code == 400
        outcome["value"] = ValueError("bad shape")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 400
        outcome["value"] = KeyError("hidden")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 400

        # DataError: rate_limit (429), decoded revert (409 + logged reason), lease_extended.
        outcome["value"] = DataError("rate_limit", "slow down")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 429

        revert = DataError("simulation_reverted", "INSUFFICIENT_OUTPUT")
        mark_lease(revert, extended=True)
        outcome["value"] = revert
        reverted = httpx.post(f"{base}/state", headers=auth, json={})
        assert reverted.status_code == 409
        assert reverted.json()["lease_extended"] is True

        # RuntimeError -> 409 authority, OSError & sqlite3.Error -> 503, Exception -> 500.
        outcome["value"] = RuntimeError("claim conflict")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 409
        outcome["value"] = OSError("disk full")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 503
        outcome["value"] = sqlite3.OperationalError("locked")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 503
        outcome["value"] = ZeroDivisionError("boom")
        assert httpx.post(f"{base}/state", headers=auth, json={}).status_code == 500
    finally:
        stop_server(server, thread)

    stderr_lines = [json.loads(line) for line in capsys.readouterr().err.splitlines() if line]
    assert any(
        line.get("reason") == "simulation_reverted: INSUFFICIENT_OUTPUT" for line in stderr_lines
    )


@pytest.mark.parametrize(
    "raw_request",
    [
        b"POST /state HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {tok}\r\n"
        b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        b"POST /state HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {tok}\r\n"
        b"Content-Length: nope\r\n\r\n",
        b"POST /state HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {tok}\r\n"
        b"Content-Length: 0\r\n\r\n",
        (
            b"POST /state HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {tok}\r\n"
            + f"Content-Length: {MAX_REQUEST_BYTES + 1}\r\n\r\n".encode()
        ),
    ],
)
def test_http_server_rejects_bad_framing_headers(tmp_path, raw_request):
    token = write_token(tmp_path)
    server, thread = start_server(lambda *_: {}, token)
    try:
        with socket.create_connection(("127.0.0.1", server.server_port), timeout=5) as conn:
            conn.sendall(raw_request.replace(b"{tok}", token.read_text().encode()))
            reply = conn.recv(4096)
        assert reply.startswith(b"HTTP/1.0 400 ")
    finally:
        stop_server(server, thread)


def test_http_server_ignores_broken_pipe_on_reply(tmp_path):
    token = write_token(tmp_path)
    dispatched = threading.Event()
    proceed = threading.Event()

    def dispatch(method, request):
        dispatched.set()
        proceed.wait(5)
        return {"ok": True}

    server, thread = start_server(dispatch, token)
    try:
        conn = socket.create_connection(("127.0.0.1", server.server_port), timeout=5)
        body = b"{}"
        conn.sendall(
            b"POST /state HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            + f"Authorization: Bearer {token.read_text()}\r\n".encode()
            + f"Content-Length: {len(body)}\r\n\r\n".encode()
            + body
        )
        assert dispatched.wait(5)
        conn.close()
        proceed.set()
    finally:
        stop_server(server, thread)


def test_serve_prints_ready_event_and_closes_backend_on_interrupt(tmp_path, monkeypatch, capsys):
    token = write_token(tmp_path)
    closed = []
    service = SimpleNamespace(
        request_type=Payload,
        dispatch=lambda *_: {},
        backend=SimpleNamespace(close=lambda: closed.append("closed")),
    )

    def interrupt(self):
        raise KeyboardInterrupt

    monkeypatch.setattr(transport.ThreadingHTTPServer, "serve_forever", interrupt)
    serve(service, token, 0)
    ready = json.loads(capsys.readouterr().out.strip())
    assert ready["event"] == "gateway_ready" and isinstance(ready["port"], int)
    assert closed == ["closed"]
