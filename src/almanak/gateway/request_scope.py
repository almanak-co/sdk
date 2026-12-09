"""Diagnostics and memoized checks that live for exactly one gateway request.

Nothing here is authority. A memoized check is reused only inside the request that ran it,
so every privileged request still performs it once; timings only reach the operator log.
"""

import os
import time
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

# Default client HTTP timeout and gateway read deadline. Operators on high-latency
# links may raise `ALMANAK_GATEWAY_TIMEOUT_SECONDS` (10 to 600 s); the gateway's read
# deadline scales 20 s below it so transient read retries still answer before the client
# times out.
DEFAULT_GATEWAY_TIMEOUT_SECONDS = 60.0
MIN_GATEWAY_TIMEOUT_SECONDS = 10.0
MAX_GATEWAY_TIMEOUT_SECONDS = 600.0
READ_DEADLINE_MARGIN_SECONDS = 20.0
READ_DEADLINE_SECONDS = DEFAULT_GATEWAY_TIMEOUT_SECONDS - READ_DEADLINE_MARGIN_SECONDS
GATEWAY_TIMEOUT_ENV = "ALMANAK_GATEWAY_TIMEOUT_SECONDS"


def gateway_timeout_seconds() -> float:
    """Operator-configured gateway request timeout in seconds, or the 60 s default."""
    raw = os.environ.get(GATEWAY_TIMEOUT_ENV)
    if raw is None or not raw.strip():
        return DEFAULT_GATEWAY_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{GATEWAY_TIMEOUT_ENV} must be a number in seconds") from None
    if not MIN_GATEWAY_TIMEOUT_SECONDS <= value <= MAX_GATEWAY_TIMEOUT_SECONDS:
        raise ValueError(
            f"{GATEWAY_TIMEOUT_ENV} must be between {MIN_GATEWAY_TIMEOUT_SECONDS:g} "
            f"and {MAX_GATEWAY_TIMEOUT_SECONDS:g} seconds"
        )
    return value


def read_deadline_seconds() -> float:
    """Seconds a gateway request may spend retrying provider reads before answering."""
    if not os.environ.get(GATEWAY_TIMEOUT_ENV, "").strip():
        return READ_DEADLINE_SECONDS
    return max(
        MIN_GATEWAY_TIMEOUT_SECONDS, gateway_timeout_seconds() - READ_DEADLINE_MARGIN_SECONDS
    )


@dataclass
class RequestScope:
    rpc: Counter = field(default_factory=Counter)
    # Monotonic time after which provider read retries stop for this request.
    read_deadline: float = field(default_factory=lambda: time.monotonic() + read_deadline_seconds())
    # Accumulated wall seconds by activity, such as provider reads or the journal lock.
    seconds: dict[str, float] = field(default_factory=dict)
    memo: dict = field(default_factory=dict)
    # HTTP exchanges with the provider; a JSON-RPC batch is one however many calls it holds.
    round_trips: int = 0

    def log_fields(self) -> dict:
        fields: dict[str, Any] = {
            "rpc_calls": sum(self.rpc.values()),
            "rpc_round_trips": self.round_trips,
        }
        fields.update({f"{k}_ms": round(v * 1000, 1) for k, v in sorted(self.seconds.items())})
        if self.rpc:
            fields["rpc"] = dict(sorted(self.rpc.items()))
        return fields


_scope: ContextVar[RequestScope | None] = ContextVar("gateway_request_scope", default=None)


@contextmanager
def request_scope() -> Iterator[RequestScope]:
    scope = RequestScope()
    token = _scope.set(scope)
    try:
        yield scope
    finally:
        _scope.reset(token)


def read_deadline() -> float | None:
    """The current gateway request's read deadline, or None outside a request."""
    scope = _scope.get()
    return None if scope is None else scope.read_deadline


def count_rpc(method: str, units: int = 1) -> None:
    scope = _scope.get()
    if scope is not None:
        scope.rpc[method] += units


def count_round_trip() -> None:
    scope = _scope.get()
    if scope is not None:
        scope.round_trips += 1


@contextmanager
def timed(activity: str) -> Iterator[None]:
    started = time.monotonic()
    try:
        yield
    finally:
        scope = _scope.get()
        if scope is not None:
            elapsed = time.monotonic() - started
            scope.seconds[activity] = scope.seconds.get(activity, 0.0) + elapsed


def once(key: Any, check: Callable[[], Any]) -> Any:
    """Run `check` once per request for `key`; failures are never retained."""
    scope = _scope.get()
    if scope is None:
        return check()
    if key not in scope.memo:
        scope.memo[key] = check()
    return scope.memo[key]


def memoized(key: Any) -> Any:
    """Return a value already memoized in the current request scope, or None."""
    scope = _scope.get()
    return None if scope is None else scope.memo.get(key)
