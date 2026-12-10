"""Loopback HTTP transport for deployment-scoped gateway services."""

from __future__ import annotations

import hmac
import json
import socket
import sqlite3
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import ValidationError

from almanak.gateway.auth import read_token
from almanak.gateway.ethereum import DataError
from almanak.gateway.request_scope import request_scope
from almanak.models import Model
from almanak.state import lease_extended

if TYPE_CHECKING:
    from almanak.gateway.service import GatewayService

MAX_REQUEST_BYTES = 8 * 1024 * 1024

Listen = int | socket.socket


def listen_address(args) -> Listen:
    """The explicit CLI port, or the loopback socket a supervisor bound and passed down."""
    fd = getattr(args, "listen_fd", None)
    return args.port if fd is None else inherited_listener(fd)


def inherited_listener(fd: int) -> socket.socket:
    sock = socket.socket(fileno=fd)
    try:
        if (
            sock.family != socket.AF_INET
            or sock.type != socket.SOCK_STREAM
            or sock.getsockname()[0] != "127.0.0.1"
        ):
            raise ValueError("gateway listener must be an inherited loopback TCP socket")
    except BaseException:
        sock.close()
        raise
    # Strategy workers and other children must not hold the gateway's port.
    sock.set_inheritable(False)
    return sock


def loopback_server(listen: Listen, handler) -> ThreadingHTTPServer:
    if isinstance(listen, int):
        return ThreadingHTTPServer(("127.0.0.1", listen), handler)
    server = ThreadingHTTPServer(listen.getsockname(), handler, bind_and_activate=False)
    server.socket.close()
    server.socket = listen
    host, port = listen.getsockname()
    server.server_address = (host, port)
    server.server_name, server.server_port = host, port
    try:
        server.server_activate()
    except BaseException:
        server.server_close()
        raise
    return server


def refusal_reason(exc: Exception) -> str:
    """Why a request was refused, for the operator's log only; the caller sees a generic reply.

    Validation errors name only the failing fields, since their text can echo request values.
    """
    if isinstance(exc, ValidationError):
        fields = sorted({".".join(map(str, error["loc"])) or "body" for error in exc.errors()})
        return ("ValidationError: " + ", ".join(fields))[:300]
    if isinstance(exc, KeyError):
        # A missing key can be a value the caller submitted, such as an unretained asset.
        return "KeyError: missing lookup key"
    return f"{type(exc).__name__}: {exc}"[:300]


def http_server(service, token_file: Path, listen: Listen, *, request_type=None, fields=None):
    if fields is None:
        from almanak.gateway.service import FIELDS

        fields = FIELDS
    read_token(token_file)
    request_type = request_type or service.request_type

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def setup(self):
            super().setup()
            self.connection.settimeout(30)

        def reply(self, status, payload, reason=None):
            body = json.dumps(payload).encode()
            method = self.path.removeprefix("/")
            # Wall time from request receipt to an encoded reply, before the write.
            # It includes waiting for the durable checkpoint lock held by another request.
            duration = time.monotonic() - self.received
            line = {
                "event": "gateway_request",
                "operation": method if method in fields else "unknown",
                "status": status,
                "duration_ms": round(duration * 1000, 1),
            }
            if reason is not None:
                line["reason"] = reason
            line.update(self.scope.log_fields())
            print(
                json.dumps(line),
                file=sys.stderr,
                flush=True,
            )
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                # The caller may die after dispatch. Recovery uses the durable record.
                pass

        def do_POST(self):
            self.received = time.monotonic()
            with request_scope() as self.scope:
                self.handle_post()

        def handle_post(self):
            try:
                # Reload trusted authentication on every request so rotation survives restart.
                supplied = self.headers.get("Authorization", "")
                if not hmac.compare_digest(supplied, "Bearer " + read_token(token_file)):
                    self.reply(401, {"error": "unauthorized", "message": "authentication failed"})
                    return
                method = self.path.removeprefix("/")
                if method not in fields or self.headers.get("Transfer-Encoding"):
                    raise ValueError("unsupported gateway operation or transfer encoding")
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    # int() echoes the header value, which must not reach the refusal log.
                    raise ValueError("gateway request has an invalid Content-Length") from None
                if not 0 < length <= MAX_REQUEST_BYTES:
                    raise ValueError("gateway request size is outside the permitted range")
                request = request_type.model_validate_json(self.rfile.read(length))
                result = service.dispatch(method, request)
                if isinstance(result, Model):
                    result = result.model_dump(mode="json")
                elif isinstance(result, tuple):
                    result = [item.model_dump(mode="json") for item in result]
                self.reply(200, {"result": result})
            except (ValueError, ValidationError, KeyError) as exc:
                self.refuse(
                    400,
                    {"error": "invalid_request", "message": "gateway request refused"},
                    exc,
                    reason=refusal_reason(exc),
                )
            except DataError as exc:
                status = 429 if exc.kind == "rate_limit" else 409
                # A decoded revert reason is contract output, bounded and printable, so
                # the gateway log names it; other refusals keep their messages out of it.
                # A stuck attempt's stop carries the revert it wraps the same way.
                decoded = "simulation_reverted" in (exc.kind, getattr(exc, "refusal_kind", None))
                reason = f"{exc.kind}: {exc}" if decoded else None
                self.refuse(status, data_error_reply(exc), exc, reason=reason)
            except RuntimeError as exc:
                self.refuse(409, {"error": "authority", "message": str(exc)}, exc)
            except (OSError, sqlite3.Error):
                # The client reads this as unavailability and counts nothing from it.
                self.reply(503, {"error": "unavailable", "message": "gateway storage unavailable"})
            except Exception as exc:
                self.refuse(500, {"error": "internal", "message": "gateway operation failed"}, exc)

        def refuse(self, status, payload, exc, reason=None):
            # A fenced request whose failure still committed a lease extension says so,
            # so the coordinator counts its lease from this answer.
            if lease_extended(exc):
                payload = {**payload, "lease_extended": True}
            self.reply(status, payload, reason=reason)

    server = loopback_server(listen, Handler)
    # Drain admitted requests before closing their adapters or finalizing native objects.
    server.daemon_threads = False
    return server


def data_error_reply(exc: DataError) -> dict:
    # The JSON-RPC code tells a contract revert from a throttled or failed read.
    reply: dict = {"error": exc.kind, "message": str(exc)}
    if exc.code is not None:
        reply["code"] = exc.code
    # A provider read that outlasted its retries; the coordinator holds instead of stopping.
    if exc.transient:
        reply["transient"] = True
    if exc.reverted:
        reply["reverted"] = True
    if exc.details:
        reply["details"] = exc.details
    return reply


def serve(service: GatewayService, token_file: Path, listen: Listen):
    server = http_server(service, token_file, listen)
    try:
        print(json.dumps({"event": "gateway_ready", "port": server.server_port}), flush=True)
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        service.backend.close()
