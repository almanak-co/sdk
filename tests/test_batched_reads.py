"""Batched JSON-RPC reads: id matching, fail-closed faults and bounded provider pushback."""

import json
import threading
import time
from collections import Counter
from types import SimpleNamespace

import httpx
import pytest
from eth_utils import keccak

from almanak.caip import ChainId
from almanak.gateway import ethereum
from almanak.gateway.ethereum import DataError, EthereumReader
from almanak.gateway.roles_storage import AuthorityReader, batch_size
from almanak.models import Chain

START = 1_000
MAINNET = Chain(chain_id=ChainId("eip155:1"), environment="mainnet")


class FakeChain:
    """Linked block headers from block 0 through `head`."""

    def __init__(self, head):
        self.head = head
        self.headers = {}
        parent = "0x" + "00" * 32
        for number in range(head + 1):
            block_hash = "0x" + keccak(text=f"block:{number}").hex()
            self.headers[number] = {
                "number": hex(number),
                "hash": block_hash,
                "parentHash": parent,
                "timestamp": hex(number),
            }
            parent = block_hash

    def result(self, method, params):
        if method == "eth_chainId":
            return "0x1"
        assert method == "eth_getBlockByNumber"
        number = self.head if params[0] == "latest" else int(params[0], 16)
        return self.headers.get(number)


class Transport:
    def __init__(self, chain):
        self.chain = chain
        self.member = self.batch = None
        # Batch requests answered with HTTP 429 before any is served.
        self.busy, self.retry_after = 0, None
        self.methods: Counter[str] = Counter()
        self.sizes: list[int] = []

    def answer(self, body):
        self.methods[body["method"]] += 1
        row = {"jsonrpc": "2.0", "id": body["id"]}
        row["result"] = self.chain.result(body["method"], body["params"])
        return self.member(body, row) if self.member else row

    def __call__(self, request):
        body = json.loads(request.content)
        if not isinstance(body, list):
            return httpx.Response(200, json=self.answer(body))
        self.sizes.append(len(body))
        if self.busy:
            self.busy -= 1
            headers = {} if self.retry_after is None else {"Retry-After": self.retry_after}
            return httpx.Response(429, headers=headers)
        rows = [self.answer(member) for member in body]
        return httpx.Response(200, json=self.batch(rows) if self.batch else rows)


@pytest.fixture
def connect():
    clients = []

    def create(chain, *, member=None, batch=None, retry_budget=0.0):
        transport = Transport(chain)
        client = httpx.Client(transport=httpx.MockTransport(transport))
        clients.append(client)
        reader = EthereumReader(
            MAINNET,
            "https://fixture.invalid",
            client=client,
            retry_budget=retry_budget,
        )
        authority = AuthorityReader(reader, reader.pin_block("latest"))
        # Faults and counts start after the observation is pinned.
        transport.member, transport.batch = member, batch
        transport.methods.clear()
        return authority, transport

    yield create
    for client in clients:
        client.close()


def read_headers(reader, first, last, in_flight=1):
    """Headers `first` through `last` in batches of the reader's batch size, in order."""
    calls = [("eth_getBlockByNumber", [hex(n), False]) for n in range(first, last + 1)]
    size = batch_size(reader)
    batches = (calls[offset : offset + size] for offset in range(0, len(calls), size))
    return [header for batch in reader.batches(batches, in_flight) for header in batch]


def expected(chain, first, last):
    return [chain.headers[n] for n in range(first, last + 1)]


@pytest.fixture
def no_backoff(monkeypatch):
    # Waits are recorded and advance a fake clock instead of sleeping.
    waits = []
    monkeypatch.setattr(ethereum, "sleep", waits.append)
    monkeypatch.setattr(ethereum, "monotonic", lambda: sum(waits))
    return waits


def test_rpc_cap_below_the_batch_size_shrinks_batches(connect):
    chain = FakeChain(START + 30)
    reader, transport = connect(chain)
    admitted = []
    reader.reader.provider_limit = SimpleNamespace(maximum=8, admit=admitted.append)
    assert read_headers(reader, START, START + 30) == expected(chain, START, START + 30)
    assert max(transport.sizes) == 8
    assert sum(admitted) == transport.methods.total()


def test_responses_are_matched_by_id_not_position(connect):
    chain = FakeChain(START + 150)
    reader, _ = connect(chain, batch=lambda rows: rows[::-1])
    assert read_headers(reader, START, START + 150) == expected(chain, START, START + 150)


def drop_block(number):
    def batch(rows):
        return [r for r in rows if not (r.get("result") or {}).get("number") == hex(number)]

    return batch


def reject(response):
    def member(body, row):
        return {key: value for key, value in {**row, **response}.items() if key != "result"}

    return member


@pytest.mark.parametrize(
    ("faults", "kind", "message"),
    [
        ({"batch": drop_block(START + 50)}, "malformed", "invalid response count"),
        ({"batch": lambda rows: rows[:1] + rows[:-1]}, "malformed", "invalid response envelope"),
        (
            {"batch": lambda rows: [*rows[:-1], {**rows[-1], "id": 10**9}]},
            "malformed",
            "response identity differs",
        ),
        (
            {"member": reject({"error": {"code": -32000}})},
            "rpc",
            r"RPC rejected the requested read \(JSON-RPC -32000\)",
        ),
        ({"member": reject({"result": None})}, "unavailable", "requested data is unavailable"),
        (
            {"batch": lambda rows: {"jsonrpc": "2.0", "id": None, "error": {"code": -32600}}},
            "rpc",
            "rejected the JSON-RPC batch",
        ),
    ],
)
def test_incomplete_or_rejected_batches_fail_closed(connect, faults, kind, message):
    reader, _ = connect(FakeChain(START + 60), **faults)
    with pytest.raises(DataError, match=message) as refused:
        read_headers(reader, START, START + 60)
    assert refused.value.kind == kind


def test_a_busy_provider_is_retried_within_bounds(connect, no_backoff):
    # 51 headers: one batch in flight, so the waits follow one batch's attempts.
    chain = FakeChain(START + 50)
    reader, transport = connect(chain)
    admitted = []
    reader.reader.provider_limit = SimpleNamespace(maximum=None, admit=admitted.append)
    before = reader.reader.rpc_count
    transport.busy = 2
    assert read_headers(reader, START, START + 50) == expected(chain, START, START + 50)
    assert no_backoff == [0.5, 1.0]
    # Each re-sent batch passed admission again and counts as new operations.
    assert sum(admitted) == transport.methods.total() + 2 * 51
    assert reader.reader.rpc_count - before == sum(admitted)


def test_a_persistently_busy_provider_fails_the_read(connect, no_backoff):
    reader, transport = connect(FakeChain(START + 50))
    transport.busy = 100
    with pytest.raises(ethereum.ProviderBusy, match="HTTP 429") as refused:
        read_headers(reader, START, START + 50)
    assert refused.value.kind == "http"
    assert no_backoff == [0.5, 1.0, 2.0, 4.0, 8.0, 8.0]
    assert transport.sizes == [51] * (ethereum.BUSY_RETRIES + 1)


def throttling(code, *, times):
    """A batch hook that answers HTTP 200 but throttles every other member `times` times."""
    left = [times]

    def batch(rows):
        if not left[0]:
            return rows
        left[0] -= 1
        throttled = rows if len(rows) == 1 else rows[1::2]
        for row in throttled:
            row.pop("result")
            row["error"] = {"code": code, "message": "exceeded compute units per second capacity"}
        return rows

    return batch


@pytest.mark.parametrize("code", [429, -32005])
def test_throttled_members_are_resent_alone_and_answered_ones_kept(connect, no_backoff, code):
    chain = FakeChain(START + 50)
    reader, transport = connect(chain, batch=throttling(code, times=2))
    admitted = []
    reader.reader.provider_limit = SimpleNamespace(maximum=None, admit=admitted.append)
    assert read_headers(reader, START, START + 50) == expected(chain, START, START + 50)
    # 51 headers: 25 throttled, then 12 of those, then the last 12 answered.
    assert transport.sizes == [51, 25, 12]
    assert no_backoff == [0.5, 1.0]
    # Every re-sent member passed admission again.
    assert sum(admitted) == transport.methods.total()


def test_persistently_throttled_members_fail_the_read_with_the_code(connect, no_backoff):
    reader, transport = connect(FakeChain(START), batch=throttling(429, times=100))
    with pytest.raises(ethereum.MembersBusy, match=r"JSON-RPC 429") as refused:
        read_headers(reader, START, START)
    assert refused.value.kind == "http"
    assert no_backoff == [0.5, 1.0, 2.0, 4.0, 8.0, 8.0]
    assert transport.sizes == [1] * (ethereum.BUSY_RETRIES + 1)


def test_a_refused_member_is_not_retried_and_names_its_code(connect, no_backoff):
    def refuse(rows):
        rows[0].pop("result")
        rows[0]["error"] = {"code": -32000, "message": "https://fixture.invalid/v2/secret"}
        return rows

    reader, transport = connect(FakeChain(START + 50), batch=refuse)
    with pytest.raises(DataError) as refused:
        read_headers(reader, START, START + 50)
    assert (
        str(refused.value)
        == "eth_getBlockByNumber: RPC rejected the requested read (JSON-RPC -32000)"
    )
    assert "secret" not in str(refused.value)
    assert (refused.value.kind, refused.value.code) == ("rpc", -32000)
    assert no_backoff == [] and transport.sizes == [51]


def test_a_long_requested_wait_fails_instead_of_waiting(connect, no_backoff):
    reader, transport = connect(FakeChain(START + 50))
    transport.busy, transport.retry_after = 1, "31"
    with pytest.raises(ethereum.ProviderBusy):
        read_headers(reader, START, START + 50)
    assert no_backoff == []
    reader, transport = connect(FakeChain(START + 50))
    transport.busy, transport.retry_after = 1, "2.5"
    read_headers(reader, START, START + 50)
    assert no_backoff == [2.5]


def single_reads(reader, *answers):
    """Answer a reader's single reads with `answers` in turn, then with the chain id."""
    sent, left = [], list(answers)

    def respond(request):
        body = json.loads(request.content)
        sent.append(body["method"])
        answer = left.pop(0) if left else {"result": "0x1"}
        if isinstance(answer, httpx.Response):
            return answer
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], **answer})

    reader._client = httpx.Client(transport=httpx.MockTransport(respond))
    return sent


@pytest.mark.parametrize(
    "throttle",
    [
        httpx.Response(429),
        {"error": {"code": 429, "message": "compute units exceeded"}},
        {"error": {"code": -32005, "message": "limit exceeded"}},
    ],
)
def test_a_throttled_single_read_fails_by_default(connect, no_backoff, throttle):
    # Execution, fork and backtest readers: a throttle fails the read at once.
    authority, _ = connect(FakeChain(START))
    sent = single_reads(authority.reader, throttle)
    with pytest.raises(DataError) as refused:
        authority.reader._rpc("eth_chainId", [])
    assert refused.value.code in ethereum.RATE_LIMITED
    assert sent == ["eth_chainId"] and no_backoff == []


@pytest.mark.parametrize(
    "throttle",
    [
        httpx.Response(429),
        {"error": {"code": 429, "message": "compute units exceeded"}},
        {"error": {"code": -32005, "message": "limit exceeded"}},
    ],
)
def test_an_observation_reader_retries_a_throttled_single_read(connect, no_backoff, throttle):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.BUSY_WAIT_LIMIT)
    reader = authority.reader
    admitted = []
    reader.provider_limit = SimpleNamespace(maximum=None, admit=admitted.append)
    before = reader.rpc_count
    sent = single_reads(reader, throttle, throttle)
    assert reader._rpc("eth_chainId", []) == "0x1"
    assert no_backoff == [0.5, 1.0] and sent == ["eth_chainId"] * 3
    # Each attempt passed admission again and counts as a new operation.
    assert admitted == [1, 1, 1] and reader.rpc_count - before == 3


def test_a_persistently_throttled_single_read_fails_with_the_providers_answer(connect, no_backoff):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.BUSY_WAIT_LIMIT)
    reader = authority.reader
    sent = single_reads(reader, *[httpx.Response(429)] * 10)
    with pytest.raises(ethereum.ProviderBusy, match="HTTP 429"):
        reader._rpc("eth_chainId", [])
    assert no_backoff == [0.5, 1.0, 2.0, 4.0, 8.0, 8.0]
    assert len(sent) == ethereum.BUSY_RETRIES + 1
    member = {"error": {"code": -32005, "message": "limit exceeded"}}
    no_backoff.clear()
    sent = single_reads(reader, *[member] * 10)
    with pytest.raises(DataError) as refused:
        reader._rpc("eth_chainId", [])
    assert (refused.value.kind, refused.value.code) == ("rpc", -32005)
    assert len(sent) == ethereum.BUSY_RETRIES + 1


def test_an_observation_read_waits_at_most_the_total_budget(connect, no_backoff):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.BUSY_WAIT_LIMIT)
    reader = authority.reader
    sent = single_reads(reader, *[httpx.Response(429, headers={"Retry-After": "10"})] * 10)
    with pytest.raises(ethereum.ProviderBusy):
        reader._rpc("eth_chainId", [])
    assert no_backoff == [10.0, 10.0, 10.0] and len(sent) == 4
    no_backoff.clear()
    sent = single_reads(reader, *[httpx.Response(429, headers={"Retry-After": "20"})] * 10)
    with pytest.raises(ethereum.ProviderBusy):
        reader._rpc("eth_chainId", [])
    assert no_backoff == [20.0] and len(sent) == 2
    assert sum(no_backoff) <= ethereum.BUSY_WAIT_LIMIT


@pytest.mark.parametrize(("latency", "sends"), [(0.1, 7), (5.0, 5), (14.9, 2)])
def test_an_observation_read_stops_within_the_budget_from_its_first_attempt(
    connect, monkeypatch, latency, sends
):
    # Each throttle takes `latency` to answer; the budget counts that time as well.
    clock = [0.0]
    monkeypatch.setattr(ethereum, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ethereum, "sleep", lambda wait: clock.__setitem__(0, clock[0] + wait))
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.BUSY_WAIT_LIMIT)
    reader = authority.reader
    sent = []

    def respond(request):
        clock[0] += latency
        sent.append(clock[0])
        return httpx.Response(429)

    reader._client = httpx.Client(transport=httpx.MockTransport(respond))
    with pytest.raises(ethereum.ProviderBusy):
        reader._rpc("eth_chainId", [])
    assert len(sent) == sends
    assert sent[-1] <= ethereum.BUSY_WAIT_LIMIT + latency


def test_single_refusals_long_waits_and_submissions_are_not_retried(connect, no_backoff):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.BUSY_WAIT_LIMIT)
    reader = authority.reader
    sent = single_reads(reader, {"error": {"code": -32000, "message": "execution reverted"}})
    with pytest.raises(DataError, match="JSON-RPC -32000"):
        reader._rpc("eth_chainId", [])
    sent = single_reads(reader, httpx.Response(429, headers={"Retry-After": "31"}))
    with pytest.raises(ethereum.ProviderBusy):
        reader._rpc("eth_chainId", [])
    assert sent == ["eth_chainId"]
    sent = single_reads(reader, httpx.Response(429))
    with pytest.raises(ethereum.ProviderBusy):
        reader._rpc("eth_sendRawTransaction", ["0x00"])
    assert sent == ["eth_sendRawTransaction"] and no_backoff == []


def test_provider_pushback_stops_overlapping_batches(connect, no_backoff, monkeypatch):
    chain = FakeChain(START + 999)
    reader, _ = connect(chain)
    lock, active, overlaps, pushed = threading.Lock(), [0], [], []
    serve = Transport.__call__

    def observed(self, request):
        body = json.loads(request.content)
        if not isinstance(body, list):
            return serve(self, request)
        first = body[0]["params"][0]
        with lock:
            if first == hex(START) and not pushed:
                # The first batch meets the provider's burst limit.
                pushed.append(len(overlaps))
                overlaps.append(0)
                return httpx.Response(429)
            active[0] += 1
            overlaps.append(active[0])
        # Keeps concurrent batches overlapping long enough to observe.
        time.sleep(0.02)
        try:
            return serve(self, request)
        finally:
            with lock:
                active[0] -= 1

    monkeypatch.setattr(Transport, "__call__", observed)
    # Four batches in flight at first; the reader must collapse the window after a 429.
    assert read_headers(reader, START, START + 999, in_flight=4) == expected(
        chain, START, START + 999
    )
    # The three sent beside the rejected one and its re-send may still overlap; every
    # request after them is sent alone.
    assert pushed == [0] and max(overlaps[:5]) > 1
    assert overlaps[5:] == [1] * (len(overlaps) - 5)
    # Ten batches of 100 headers and the one re-send.
    assert len(overlaps) == 10 + 1


def test_create_waits_longer_than_other_gateway_requests(monkeypatch):
    from almanak.gateway import client

    timeouts = []

    class Http:
        def post(self, url, *, headers, json, timeout):
            timeouts.append((url.rsplit("/", 1)[1], timeout))
            return httpx.Response(200, json={"result": {}})

    gateway = client.GatewayClient.__new__(client.GatewayClient)
    gateway.endpoint, gateway.token, gateway.http = "http://127.0.0.1:1", "token", Http()
    config = object()
    monkeypatch.setattr(gateway, "configuration", lambda: config)
    monkeypatch.setattr(client, "checkpoint_from_json", lambda _: SimpleNamespace(config=config))
    gateway.create(config, None)
    gateway.request("state")
    assert timeouts == [("create", client.CREATE_TIMEOUT), ("state", httpx.USE_CLIENT_DEFAULT)]
    assert client.CREATE_TIMEOUT >= 300 and httpx.Client(timeout=60).timeout.read == 60


def header(number, block_hash="0x" + "11" * 32):
    return {"result": {"number": hex(number), "hash": block_hash, "timestamp": "0x1"}}


@pytest.mark.parametrize(
    ("method", "error", "expected"),
    [
        ("eth_getCode", ethereum.ProviderBusy("eth_getCode", None), True),
        ("eth_call", DataError("rpc", "limit", code=-32005), True),
        ("eth_getBalance", DataError("transport", "transport failed"), True),
        ("eth_getLogs", ethereum.ProviderFault("http", "HTTP 503"), True),
        ("eth_getBlockByNumber", DataError("unavailable", "null"), True),
        ("eth_getBlockByHash", DataError("unavailable", "null"), True),
        # A null answer to any other read is data, not provider lag.
        ("eth_call", DataError("unavailable", "null"), False),
        ("eth_getCode", DataError("http", "HTTP 400", code=-32602), False),
        ("eth_call", DataError("rpc", "execution reverted", code=3), False),
        ("eth_getBlockByNumber", DataError("malformed", "bad envelope"), False),
        # Submissions and fork control are never re-sent.
        ("eth_sendRawTransaction", DataError("transport", "transport failed"), False),
        ("eth_sendRawTransaction", ethereum.ProviderBusy("send", None), False),
        ("anvil_setBalance", ethereum.ProviderBusy("anvil", None), False),
    ],
)
def test_transient_read_classification(method, error, expected):
    assert ethereum.transient(method, error) is expected


def test_http_5xx_is_a_provider_fault(connect):
    authority, _ = connect(FakeChain(START))
    single_reads(authority.reader, httpx.Response(502))
    with pytest.raises(ethereum.ProviderFault) as fault:
        authority.reader._rpc("eth_chainId", [])
    # A reader without a retry budget fails at once and does not hold the coordinator.
    assert fault.value.kind == "http" and not fault.value.transient


@pytest.mark.parametrize(
    "failure",
    [
        httpx.Response(429),
        httpx.Response(503),
        {"error": {"code": -32005, "message": "limit exceeded"}},
        {"result": None},
    ],
)
def test_an_execution_reader_waits_out_a_lagging_or_failing_block_read(
    connect, no_backoff, failure
):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.EXECUTION_RETRY_BUDGET)
    reader = authority.reader
    sent = single_reads(reader, failure, failure, header(START + 1))
    block = reader.pin_block(START + 1)
    assert block.number == START + 1 and reader._pinned == block
    assert no_backoff == [0.5, 1.0] and sent == ["eth_getBlockByNumber"] * 3


def test_a_block_that_stays_unavailable_fails_transient_within_the_execution_budget(
    connect, no_backoff
):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.EXECUTION_RETRY_BUDGET)
    sent = single_reads(authority.reader, *[{"result": None}] * 10)
    with pytest.raises(DataError) as unavailable:
        authority.reader.pin_block(START + 1)
    assert unavailable.value.kind == "unavailable" and unavailable.value.transient
    # 0.5 + 1 + 2 + 4 fits the 8 s budget; the next 8 s wait does not.
    assert no_backoff == [0.5, 1.0, 2.0, 4.0] and len(sent) == 5
    assert sum(no_backoff) <= ethereum.EXECUTION_RETRY_BUDGET


def test_a_reader_without_a_budget_neither_retries_nor_marks(connect, no_backoff):
    authority, _ = connect(FakeChain(START))
    sent = single_reads(authority.reader, {"result": None})
    with pytest.raises(DataError) as unavailable:
        authority.reader.pin_block(START + 1)
    assert not unavailable.value.transient and sent == ["eth_getBlockByNumber"]
    assert no_backoff == []


def test_a_local_fork_reader_fails_at_once_even_with_a_budget(no_backoff):
    # A crashed or reset anvil must stop a fork run, not hold it.
    reader = EthereumReader(
        MAINNET,
        "http://127.0.0.1:8545",
        client=httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(503))),
        local_transport=True,
        retry_budget=ethereum.EXECUTION_RETRY_BUDGET,
    )
    with pytest.raises(ethereum.ProviderFault) as fault:
        reader._rpc("eth_chainId", [])
    assert not fault.value.transient and no_backoff == []


def test_a_throttled_batch_that_outlasts_its_bounds_is_transient(connect, no_backoff):
    chain = FakeChain(START + 10)
    reader, transport = connect(chain)
    transport.busy = ethereum.BUSY_RETRIES + 1
    with pytest.raises(ethereum.ProviderBusy) as busy:
        read_headers(reader, START, START + 10)
    assert busy.value.transient


def test_a_throttled_batch_outside_the_read_allowlist_is_not_transient(connect, no_backoff):
    reader, transport = connect(FakeChain(START))
    transport.busy = ethereum.BUSY_RETRIES + 1
    batches = [[("anvil_setBalance", ["0x" + "00" * 20, "0x1"])]]
    with pytest.raises(ethereum.ProviderBusy) as busy:
        list(reader.reader._rpc_batches(batches, 1))
    assert not busy.value.transient


@pytest.mark.parametrize(
    ("code", "message", "expected"),
    [
        (-32000, "header not found", True),
        (-32000, "Unknown block", True),
        (-32001, "Block not found: 0xabc", True),
        (-32000, "execution reverted", False),
        (-32000, "missing trie node", False),
        (-32602, "header not found", False),
    ],
)
def test_a_block_the_backend_has_not_served_is_transient(
    connect, no_backoff, code, message, expected
):
    authority, _ = connect(FakeChain(START), retry_budget=ethereum.EXECUTION_RETRY_BUDGET)
    reader = authority.reader
    error = {"error": {"code": code, "message": message}}
    sent = single_reads(reader, error, {"result": "0x01"})
    pinned = {"blockHash": "0x" + "11" * 32, "requireCanonical": True}
    if expected:
        assert reader._rpc("eth_call", [{"to": "0x" + "00" * 20}, pinned]) == "0x01"
        assert sent == ["eth_call", "eth_call"] and no_backoff == [0.5]
        return
    with pytest.raises(DataError) as refused:
        reader._rpc("eth_call", [{"to": "0x" + "00" * 20}, pinned])
    assert refused.value.kind == "rpc" and not refused.value.transient
    assert sent == ["eth_call"]


def test_a_block_not_served_message_keeps_only_the_code(connect, no_backoff):
    authority, _ = connect(FakeChain(START))
    secret = "header not found at https://base.example/v2/KEY"
    single_reads(authority.reader, {"error": {"code": -32000, "message": secret}})
    with pytest.raises(ethereum.BlockNotServed) as lagging:
        authority.reader._rpc("eth_getBalance", ["0x" + "00" * 20, "latest"])
    assert "KEY" not in str(lagging.value) and lagging.value.code == -32000


def test_retries_stop_at_the_gateway_request_read_deadline(connect, no_backoff):
    """Each read has its own budget, but no wait may end past the request's deadline."""
    from almanak.gateway.request_scope import request_scope

    authority, _ = connect(FakeChain(START), retry_budget=ethereum.EXECUTION_RETRY_BUDGET)
    reader = authority.reader
    throttle = httpx.Response(429)
    with request_scope() as scope:
        # The fake clock is the sum of waits; the request may wait 10 s in total.
        scope.read_deadline = 10.0
        # The first read waits 0.5 + 1 + 2 + 4 within its own budget, then passes.
        sent = single_reads(reader, *[throttle] * 4)
        assert reader._rpc("eth_chainId", []) == "0x1" and len(sent) == 5
        # The next read has 2.5 s of the request left: it waits 0.5 and 1, then the
        # 2 s wait would end past the deadline, so it fails transient at once.
        sent = single_reads(reader, *[throttle] * 10)
        with pytest.raises(ethereum.ProviderBusy) as busy:
            reader._rpc("eth_chainId", [])
    assert busy.value.transient and len(sent) == 3
    assert no_backoff == [0.5, 1.0, 2.0, 4.0, 0.5, 1.0]
    assert sum(no_backoff) <= 10.0


def test_a_re_send_ends_by_the_read_deadline_and_a_first_attempt_keeps_its_timeout(
    connect, no_backoff
):
    """A re-send's provider timeout is what the request has left; none is sent past it."""
    from almanak.gateway.request_scope import request_scope

    authority, _ = connect(FakeChain(START), retry_budget=ethereum.EXECUTION_RETRY_BUDGET)
    reader = authority.reader
    timeouts = []

    def answer(*answers):
        sent = single_reads(reader, *answers)
        post = reader._client.post

        def recording(*args, **kwargs):
            timeouts.append(kwargs["timeout"])
            return post(*args, **kwargs)

        reader._client.post = recording
        return sent

    throttle = httpx.Response(429)
    with request_scope() as scope:
        # The fake clock is the sum of waits; 4 s of the request remain after the first.
        scope.read_deadline = 4.5
        answer(throttle)
        assert reader._rpc("eth_chainId", []) == "0x1"
        assert timeouts == [httpx.USE_CLIENT_DEFAULT, 4.0]
        # A request already past its deadline reads once, then fails transient at once.
        scope.read_deadline = 0.0
        timeouts.clear()
        sent = answer(throttle, throttle)
        with pytest.raises(ethereum.ProviderBusy) as busy:
            reader._rpc("eth_chainId", [])
    assert busy.value.transient and len(sent) == 1 and timeouts == [httpx.USE_CLIENT_DEFAULT]


@pytest.fixture
def clock(monkeypatch):
    """A fake clock that both waits and provider attempts advance; nothing sleeps."""
    now, waits = [0.0], []

    def wait(seconds):
        waits.append(seconds)
        now[0] += seconds

    monkeypatch.setattr(ethereum, "sleep", wait)
    monkeypatch.setattr(ethereum, "monotonic", lambda: now[0])
    return now, waits


def timed_reads(reader, now, *attempts):
    """Answer a reader's single reads in turn; each attempt is (seconds taken, answer).

    An answer of None is a provider timeout. `sent` records each attempt's method and
    the read timeout the client gave it.
    """
    sent, left = [], list(attempts)

    def respond(request):
        body = json.loads(request.content)
        sent.append((body["method"], request.extensions["timeout"]["read"]))
        took, answer = left.pop(0)
        now[0] += took
        if answer is None:
            raise httpx.ReadTimeout("timed out", request=request)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], **answer})

    reader._client = httpx.Client(
        transport=httpx.MockTransport(respond), timeout=ethereum.PROVIDER_TIMEOUT
    )
    return sent


TIMEOUT = ethereum.PROVIDER_TIMEOUT
BUDGET = ethereum.EXECUTION_RETRY_BUDGET


def test_a_read_that_timed_out_is_sent_once_more(connect, clock):
    """The timeout outlasts the execution budget, and the read still gets one re-send."""
    now, waits = clock
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    sent = timed_reads(authority.reader, now, (TIMEOUT, None), (0.2, {"result": "0x1"}))
    assert authority.reader._rpc("eth_chainId", []) == "0x1"
    # The re-send follows the first backoff and may take the budget, not the full timeout.
    assert sent == [("eth_chainId", TIMEOUT), ("eth_chainId", BUDGET)]
    assert waits == [ethereum.BUSY_BACKOFF]


def test_a_read_that_keeps_timing_out_ends_within_its_stated_bound(connect, clock):
    now, waits = clock
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    attempts = [(TIMEOUT, None), (BUDGET, None), (0.1, {"result": "0x1"})]
    sent = timed_reads(authority.reader, now, *attempts)
    with pytest.raises(DataError) as failed:
        authority.reader._rpc("eth_chainId", [])
    assert failed.value.kind == "transport" and failed.value.transient
    assert len(sent) == 2 and waits == [ethereum.BUSY_BACKOFF]
    assert now[0] == TIMEOUT + ethereum.BUSY_BACKOFF + BUDGET == 23.5


@pytest.mark.parametrize(
    ("took", "resend"),
    [
        # Budget left for the first backoff: the bounds are the ones a quick failure has.
        (BUDGET - ethereum.BUSY_BACKOFF, TIMEOUT),
        # Less than the first backoff left: the one re-send, bounded by the budget.
        (BUDGET - ethereum.BUSY_BACKOFF + 0.1, BUDGET),
    ],
)
def test_only_a_first_attempt_that_spent_the_budget_gets_the_bounded_re_send(
    connect, clock, took, resend
):
    now, waits = clock
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    sent = timed_reads(authority.reader, now, (took, None), (0.1, {"result": "0x1"}))
    assert authority.reader._rpc("eth_chainId", []) == "0x1"
    assert [timeout for _, timeout in sent] == [TIMEOUT, resend]
    assert waits == [ethereum.BUSY_BACKOFF]


def test_a_later_attempt_past_the_budget_is_not_sent_again(connect, clock):
    """The one re-send belongs to the first attempt; a later slow failure ends the read."""
    now, waits = clock
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    attempts = [(1.0, None), (TIMEOUT, None), (0.1, {"result": "0x1"})]
    sent = timed_reads(authority.reader, now, *attempts)
    with pytest.raises(DataError) as failed:
        authority.reader._rpc("eth_chainId", [])
    assert failed.value.transient and len(sent) == 2
    assert [timeout for _, timeout in sent] == [TIMEOUT, TIMEOUT]


def test_a_submission_that_timed_out_is_never_sent_again(connect, clock):
    now, waits = clock
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    sent = timed_reads(authority.reader, now, (TIMEOUT, None), (0.1, {"result": "0x1"}))
    with pytest.raises(DataError) as failed:
        authority.reader._rpc("eth_sendRawTransaction", ["0x00"])
    assert failed.value.kind == "transport" and not failed.value.transient
    assert len(sent) == 1 and waits == []


def test_a_reader_without_a_budget_does_not_re_send_a_timeout(connect, clock):
    now, waits = clock
    authority, _ = connect(FakeChain(START))
    sent = timed_reads(authority.reader, now, (TIMEOUT, None), (0.1, {"result": "0x1"}))
    with pytest.raises(DataError) as failed:
        authority.reader._rpc("eth_chainId", [])
    assert not failed.value.transient and len(sent) == 1 and waits == []


@pytest.mark.parametrize(
    ("deadline", "timeouts"),
    [
        # 4.5 s of the request remain after the backoff, less than the budget.
        (TIMEOUT + 5.0, [TIMEOUT, 4.5]),
        # The backoff would end past the request's deadline: nothing is re-sent.
        (TIMEOUT + 0.2, [TIMEOUT]),
    ],
)
def test_the_re_send_after_a_timeout_ends_by_the_read_deadline(connect, clock, deadline, timeouts):
    from almanak.gateway.request_scope import request_scope

    now, waits = clock
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    sent = timed_reads(authority.reader, now, (TIMEOUT, None), (4.5, None))
    with request_scope() as scope:
        scope.read_deadline = deadline
        with pytest.raises(DataError) as failed:
            authority.reader._rpc("eth_chainId", [])
    assert failed.value.transient and [timeout for _, timeout in sent] == timeouts
    assert now[0] <= deadline or len(sent) == 1


def test_pruned_state_is_a_named_refusal_and_is_not_sent_again(connect, no_backoff):
    authority, _ = connect(FakeChain(START), retry_budget=BUDGET)
    message = "missing trie node 5f3a (path ) state 0x9c is not available at https://x/KEY"
    sent = single_reads(authority.reader, {"error": {"code": -32000, "message": message}})
    pinned = {"blockHash": "0x" + "11" * 32, "requireCanonical": True}
    with pytest.raises(DataError) as refused:
        authority.reader._rpc("eth_call", [{"to": "0x" + "00" * 20}, pinned])
    assert not isinstance(refused.value, ethereum.BlockNotServed)
    assert refused.value.kind == "rpc" and not refused.value.transient
    assert str(refused.value) == (
        "eth_call: RPC rejected the requested read"
        " (JSON-RPC -32000: the endpoint does not serve state at that block)"
    )
    assert sent == ["eth_call"] and no_backoff == []


def test_an_empty_batch_sends_nothing(connect):
    """JSON-RPC 2.0 refuses an empty batch, so no calls answer with no results."""
    authority, transport = connect(FakeChain(START))
    assert authority.reader.batch([]) == []
    assert authority.reader.batch_many([]) == []
    assert not transport.methods and transport.sizes == []


def test_batch_many_splits_concurrently_and_supports_allow_none(connect):
    from almanak.gateway.request_scope import request_scope

    chain = FakeChain(START + 40)
    authority, transport = connect(chain)
    calls = [("eth_getBlockByNumber", [hex(START + i), False]) for i in range(25)]
    calls.append(("eth_getBlockByNumber", [hex(START + 999), False]))
    with request_scope() as scope:
        results = authority.reader.batch_many(calls, chunk_size=10, in_flight=3, allow_none=True)
    assert len(results) == 26
    assert results[:25] == [chain.headers[START + i] for i in range(25)]
    assert results[25] is None
    assert transport.sizes == [10, 10, 6]
    assert scope.round_trips == 3
    assert scope.rpc["eth_getBlockByNumber"] == 26


def test_ethereum_reader_local_transport_disables_env_proxies_and_bounds_json(monkeypatch):
    local = EthereumReader(MAINNET, "http://127.0.0.1:8545", local_transport=True)
    try:
        assert local._client._trust_env is False
    finally:
        local.__exit__()

    def deep_json(self):
        raise RecursionError("maximum recursion depth exceeded")

    deep_client = httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"{}"))
    )
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=deep_client)
        monkeypatch.setattr(httpx.Response, "json", deep_json)
        with pytest.raises(DataError, match="nesting limit") as refused:
            reader._rpc("eth_chainId", [])
        assert refused.value.kind == "malformed"
    finally:
        monkeypatch.undo()
        deep_client.close()

    monkeypatch.setattr(ethereum, "MAX_RPC_RESPONSE_BYTES", 32)
    big_client = httpx.Client(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200, json={"jsonrpc": "2.0", "id": 1, "result": "0x" + "1" * 64}
            )
        )
    )
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=big_client)
        with pytest.raises(DataError, match="size limit") as refused:
            reader._rpc("eth_chainId", [])
        assert refused.value.kind == "malformed"
    finally:
        big_client.close()


def test_audit_outcomes_batches_receipts_and_deduplicated_headers():
    from almanak.gateway.execution import EvmGateway, audit_outcomes_batched
    from almanak.gateway.request_scope import request_scope
    from almanak.models import Block

    chain = FakeChain(START + 10)
    round_trips = 0

    def respond(request):
        nonlocal round_trips
        round_trips += 1
        body = json.loads(request.content)
        items = body if isinstance(body, list) else [body]
        rows = []
        for item in items:
            method, params = item["method"], item["params"]
            if method == "eth_chainId":
                result = "0x1"
            elif method == "eth_getTransactionReceipt":
                number = int(params[0][-2:], 16)
                result = {
                    "transactionHash": params[0],
                    "blockHash": chain.headers[START + number]["hash"],
                }
            elif method == "eth_getBlockByNumber":
                result = chain.headers[int(params[0], 16)]
            else:
                raise AssertionError((method, params))
            rows.append({"jsonrpc": "2.0", "id": item["id"], "result": result})
        return httpx.Response(200, json=rows if isinstance(body, list) else rows[0])

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)

        # Two outcomes share the same block; 10 outcomes total.
        outcomes = tuple(
            SimpleNamespace(
                tx_hash="0x" + "ab" * 31 + f"{(i // 2):02x}",
                operation=SimpleNamespace(
                    target=SimpleNamespace(fund=SimpleNamespace(chain=MAINNET))
                ),
                after=SimpleNamespace(
                    block=Block(
                        chain=MAINNET,
                        number=START + (i // 2),
                        hash=chain.headers[START + (i // 2)]["hash"],
                        timestamp=START + (i // 2),
                    )
                ),
            )
            for i in range(10)
        )
        with request_scope() as scope:
            # Verify chain once, then 10 receipts + 5 unique headers go in 1 batched round trip.
            backend = object.__new__(EvmGateway)
            backend.reader = reader
            backend.guard = lambda: None
            backend.config = SimpleNamespace()
            backend_connector = SimpleNamespace(requests=None, external_effects=None)
            type_backup = EvmGateway.connector
            try:
                EvmGateway.connector = property(lambda _self: backend_connector)  # type: ignore[assignment]
                backend.audit_outcomes(SimpleNamespace(outcomes=outcomes))
                assert scope.round_trips == 2
                assert scope.rpc["eth_getTransactionReceipt"] == 10
                assert scope.rpc["eth_getBlockByNumber"] == 5

                # Single outcome uses sequential path cleanly.
                backend.audit_outcomes(SimpleNamespace(outcomes=outcomes[:1]))
            finally:
                EvmGateway.connector = type_backup  # type: ignore[assignment]

        # A missing receipt or altered block hash still raises reorganization.
        bad_block = outcomes[0].after.block.model_copy(update={"hash": "0x" + "ff" * 32})
        bad_outcome = SimpleNamespace(
            tx_hash=outcomes[0].tx_hash,
            operation=outcomes[0].operation,
            after=SimpleNamespace(block=bad_block),
        )
        with pytest.raises(DataError, match="absent from this chain history"):
            audit_outcomes_batched(reader, [bad_outcome, outcomes[1]])
    finally:
        client.close()


def test_prove_caches_context_proof_and_prefetch_parallelizes_chunks():
    from almanak.gateway.roles_storage import ReadPlan

    chain = FakeChain(START + 5)
    head_header = chain.headers[START + 5]
    probe_word = (
        int(head_header["timestamp"], 16).to_bytes(32, "big")
        + int(head_header["number"], 16).to_bytes(32, "big")
        + bytes.fromhex(head_header["parentHash"][2:])
    )
    probe_calls = 0
    sizes: list[int] = []

    def respond(request):
        nonlocal probe_calls
        body = json.loads(request.content)
        if isinstance(body, list):
            sizes.append(len(body))
        items = body if isinstance(body, list) else [body]
        rows = []
        for item in items:
            method, params = item["method"], item["params"]
            if method == "eth_call":
                probe_calls += 1
                result = "0x" + probe_word.hex()
            elif method == "eth_getStorageAt":
                result = "0x" + "0" * 63 + "1"
            else:
                result = chain.result(method, params)
            rows.append({"jsonrpc": "2.0", "id": item["id"], "result": result})
        return httpx.Response(200, json=rows if isinstance(body, list) else rows[0])

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)
        pinned = reader.pin_block("latest")
        reader._verify_context = True
        reader._remember(head_header)
        assert reader._prove(head_header["hash"]) == START + 5
        assert reader._prove(head_header["hash"]) == START + 5
        assert probe_calls == 1

        # Multi-chunk AuthorityReader.prefetch runs bounded concurrent batches.
        reader._verify_context = False
        reader.provider_limit = SimpleNamespace(maximum=2, admit=lambda _n: None)
        plan = ReadPlan()
        plan.reads = tuple(("eth_getStorageAt", ("0x" + "aa" * 20, hex(i))) for i in range(5))
        prefetched = AuthorityReader(reader, pinned, plan)
        assert len(prefetched.prefetched) == 5
        assert sizes == [2, 2, 1]
    finally:
        client.close()


def test_check_submission_and_estimate_execution_batch_nonce_and_reuse_current():
    from almanak.gateway.execution import EvmGateway
    from almanak.gateway.request_scope import request_scope

    calls = []
    pending_count = "0x7"

    def respond(request):
        body = json.loads(request.content)
        calls.append(body)
        if isinstance(body, list):
            rows = []
            for m in body:
                val = pending_count if m["params"][1] == "pending" else "0x7"
                rows.append({"jsonrpc": "2.0", "id": m["id"], "result": val})
            return httpx.Response(200, json=rows)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": "0x1"})

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)
        submitter = SimpleNamespace(address="0x" + "ab" * 20)
        backend = object.__new__(EvmGateway)
        backend.reader = reader
        backend.config = SimpleNamespace(
            accounts=SimpleNamespace(
                binding=lambda _acct: SimpleNamespace(profile=SimpleNamespace(submitter=submitter))
            )
        )
        observed = []
        backend.observe = lambda state: observed.append(state) or ()
        backend.own_observer = lambda pending: None
        backend.verify_authority = lambda permissions, account: None
        backend.expired_at_head = lambda op: False
        backend.validate_current = lambda pending: SimpleNamespace(native_balance=42)
        backend.prepare_fees = lambda state, op, before, tx, attempt_id: {"gas": 21000}

        pending = SimpleNamespace(
            tx_hash="0x" + "12" * 32,
            nonce=7,
            operation=SimpleNamespace(account="main"),
        )
        with request_scope():
            backend.check_submission(pending, "manifest")
            assert backend.payer_balance(SimpleNamespace(pending=pending)) == 42
        assert observed == []

        execution = SimpleNamespace(
            submitter=submitter,
            to="0x" + "cd" * 20,
            value=0,
            data="0x",
            binding=SimpleNamespace(profile=SimpleNamespace()),
        )
        nonce, fees = backend.estimate_execution(
            SimpleNamespace(released=()), pending.operation, SimpleNamespace(), execution
        )
        assert (nonce, fees) == (7, {"gas": 21000})

        pending_count = "0x8"
        with pytest.raises(DataError, match="unknown pending transaction"):
            backend.estimate_execution(
                SimpleNamespace(released=()), pending.operation, SimpleNamespace(), execution
            )
    finally:
        client.close()


def test_payer_balance_reuses_memoized_current_snapshot_and_batches_nonce_counts():
    from almanak.gateway.execution import EvmGateway, submitter_counts
    from almanak.gateway.request_scope import once, request_scope

    calls = []

    def respond(request):
        body = json.loads(request.content)
        calls.append(body)
        if isinstance(body, list):
            return httpx.Response(
                200,
                json=[{"jsonrpc": "2.0", "id": m["id"], "result": "0x7"} for m in body],
            )
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": "0x1"})

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)
        backend = object.__new__(EvmGateway)
        backend.reader = reader
        observed = []
        backend.observe = lambda state: observed.append(state) or ()
        backend.own_observer = lambda pending: None
        pending = SimpleNamespace(tx_hash="0x" + "12" * 32)
        with request_scope():
            once(
                ("submission", MAINNET, pending.tx_hash, "current"),
                lambda: SimpleNamespace(native_balance=42),
            )
            assert backend.payer_balance(SimpleNamespace(pending=pending)) == 42
        assert observed == []

        assert submitter_counts(reader, "0x" + "ab" * 20) == [7, 7]
        assert isinstance(calls[-1], list) and len(calls[-1]) == 2
    finally:
        client.close()


def test_gateway_timeout_and_read_deadline_scale_with_operator_env(tmp_path, monkeypatch):
    from almanak.gateway.client import GatewayClient
    from almanak.gateway.request_scope import (
        GATEWAY_TIMEOUT_ENV,
        gateway_timeout_seconds,
        read_deadline_seconds,
    )

    token = tmp_path / "gateway-auth.token"
    token.write_text("a" * 64)
    token.chmod(0o600)

    monkeypatch.delenv(GATEWAY_TIMEOUT_ENV, raising=False)
    assert gateway_timeout_seconds() == 60.0
    assert read_deadline_seconds() == 40.0

    monkeypatch.setenv(GATEWAY_TIMEOUT_ENV, "120")
    assert gateway_timeout_seconds() == 120.0
    assert read_deadline_seconds() == 100.0
    client = GatewayClient("http://127.0.0.1:9999", token)
    try:
        assert client.http.timeout.read == 120.0
    finally:
        client.close()

    explicit = GatewayClient("http://127.0.0.1:9999", token, timeout=90.0)
    try:
        assert explicit.http.timeout.read == 90.0
    finally:
        explicit.close()

    for bad in ("not-a-number", "5", "999"):
        monkeypatch.setenv(GATEWAY_TIMEOUT_ENV, bad)
        with pytest.raises(ValueError, match=GATEWAY_TIMEOUT_ENV):
            gateway_timeout_seconds()


@pytest.mark.parametrize("scoped", [False, True])
def test_gateway_service_broadcast_reuses_validated_current_snapshot(tmp_path, monkeypatch, scoped):
    """End-to-end GatewayService broadcast populates the current snapshot before budget checks."""
    from almanak.gateway.execution import EvmGateway
    from almanak.gateway.request_scope import request_scope
    from almanak.gateway.routing import ChainRouter
    from tests.test_expired_attempt_release import fenced_service, v4_attempt

    state, pending, _ = v4_attempt("swap", unsent=True)
    chain = pending.operation.target.fund.chain
    submitter = state.config.accounts.binding(pending.operation.account).profile.submitter
    rpc_log = []

    def respond(request):
        body = json.loads(request.content)
        items = body if isinstance(body, list) else [body]
        rows = []
        for item in items:
            rpc_log.append(item["method"])
            method = item["method"]
            if method == "eth_getTransactionByHash":
                result = None
            elif method == "eth_getTransactionCount":
                result = hex(pending.nonce)
            elif method == "eth_sendRawTransaction":
                result = pending.tx_hash
            else:
                raise AssertionError(f"unexpected RPC {method}")
            rows.append({"jsonrpc": "2.0", "id": item["id"], "result": result})
        return httpx.Response(200, json=rows if isinstance(body, list) else rows[0])

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(chain, "https://fixture.invalid", client=client)
        adapter = object.__new__(EvmGateway)
        adapter.reader = reader
        adapter.config = state.config
        adapter.guard = lambda: None
        adapter.audit_history = lambda _s: None
        adapter.validate_pending = lambda _p: None
        adapter.verify_authority = lambda _perm, _acct: None
        adapter.expired_at_head = lambda _op: False
        observe_calls = []
        validate_calls = []
        budget_balances = []
        adapter.observe = lambda s: observe_calls.append(s) or ()
        adapter.own_observer = lambda _p: None

        def validate_current(p):
            validate_calls.append(p.tx_hash)
            return SimpleNamespace(native_balance=pending.before.native_balance)

        adapter.validate_current = validate_current
        adapter.validate_fee_budget = lambda _s, _p, bal: budget_balances.append(bal)

        # Enable execution_gas so authorize_submission runs on broadcast.
        monkeypatch.setattr(
            "almanak.gateway.production_config.execution_gas", lambda _cfg: object()
        )
        monkeypatch.setattr("almanak.gateway.execution.execution_gas", lambda _cfg: object())

        if scoped:
            service = fenced_service(tmp_path, state, adapter)
            service.backend = ChainRouter(state.config, {chain: lambda: adapter})
            monkeypatch.setattr("almanak.gateway.scoped_service.project", lambda s, _c: s)
            monkeypatch.setattr("almanak.work.project", lambda s, _c: s)
            monkeypatch.setattr("almanak.work.merge", lambda _s, _c, local: local)
        else:
            service = fenced_service(tmp_path, state, adapter)

        request = SimpleNamespace(coordinator="coordinator", chain=chain if scoped else None)
        body = service.journal.read_fenced("coordinator")
        commit = service.fenced_commit(request)
        with request_scope():
            result, failure = service.run_fenced("broadcast", request, body, commit, durable=commit)
        assert failure is None and result is True
        # observe() was never called; validate_current ran once and fed payer_balance.
        assert observe_calls == []
        assert validate_calls == [pending.tx_hash]
        assert budget_balances == [pending.before.native_balance]
        # authorize_submission skips eth_getTransactionByHash (2 total: prepare + broadcast).
        assert rpc_log.count("eth_getTransactionByHash") == 2
        assert rpc_log.count("eth_sendRawTransaction") == 1
        assert submitter.address is not None

        # A budget refusal stops before clearing unsent or sending bytes.
        state2, _, _ = v4_attempt("swap", unsent=True)
        refused_dir = tmp_path / "refused"
        refused_dir.mkdir()
        service2 = fenced_service(refused_dir, state2, adapter)
        rpc_log.clear()

        def refuse_budget(_s, _p, _bal):
            raise DataError("gas_budget", "payer balance cannot cover execution")

        adapter.validate_fee_budget = refuse_budget
        req2 = SimpleNamespace(coordinator="coordinator", chain=None)
        body2 = service2.journal.read_fenced("coordinator")
        commit2 = service2.fenced_commit(req2)
        with request_scope(), pytest.raises(DataError, match="cannot cover execution") as refused:
            service2.run_fenced("broadcast", req2, body2, commit2, durable=commit2)
        assert refused.value.kind == "gas_budget"
        assert "eth_sendRawTransaction" not in rpc_log
        assert service2.journal.load().pending.unsent is True
    finally:
        client.close()


def test_op_fees_pinned_parameters_batches_into_two_waves_and_memoizes_in_scope():
    import gzip
    from pathlib import Path

    from almanak.gateway.op_fees import (
        GAS_PRICE_ORACLE,
        IMPLEMENTATION_SLOT,
        FjordParameters,
        exposure_bound,
        pinned_parameters,
        read_parameters,
    )
    from almanak.gateway.request_scope import request_scope

    raw = json.loads(
        gzip.decompress(
            (Path(__file__).parent / "fixtures/base-fjord-fee-reads.json.gz").read_bytes()
        )
    )
    case = raw["cases"][0]
    expected = FjordParameters.model_validate_json(json.dumps(case["parameters"]))
    rows = {
        json.dumps([r["method"], r["params"]], sort_keys=True): r["result"] for r in raw["reads"]
    }
    batch_sizes: list[int] = []

    def answer(item):
        result = rows[json.dumps([item["method"], item["params"]], sort_keys=True)]
        return {"jsonrpc": "2.0", "id": item["id"], "result": result}

    def respond(request):
        body = json.loads(request.content)
        if isinstance(body, list):
            batch_sizes.append(len(body))
            return httpx.Response(200, json=[answer(item) for item in body])
        return httpx.Response(200, json=answer(body))

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(expected.block.chain, "https://archive.invalid", client=client)
        reader.verify_chain()
        with request_scope() as scope:
            first = read_parameters(reader, expected.block)
            assert first == expected
            # 1 pin_block + 1 batch of 14 (proxies, slots, 10 calls) + 1 batch of 2 (impl codes).
            assert batch_sizes == [14, 2]
            assert scope.round_trips == 3
            # Repeat reads and exposure_bound at the same block inside one request do 0 RPCs.
            second = read_parameters(reader, expected.block)
            bound = exposure_bound(reader, expected.block, 250_000, 196, 20_000)
            assert second == expected and bound > 0
            assert scope.round_trips == 3
            assert batch_sizes == [14, 2]
    finally:
        client.close()

    # Sequential fallback when a fake reader lacks batch_many (and without `chain`).
    class SequentialFakeReader:
        def __init__(self):
            self._pinned = None
            self.calls = 0

        def pin_block(self, number):
            assert number == expected.block.number
            self._pinned = expected.block
            return expected.block

        def _rpc(self, method, params):
            self.calls += 1
            return rows[json.dumps([method, params], sort_keys=True)]

        def call(self, to, signature, block, *, outputs=("uint256",)):
            from almanak.gateway.ethereum import decode_call, encode_call

            self.calls += 1
            params = [
                encode_call(to, signature),
                {"blockHash": block.hash, "requireCanonical": True},
            ]
            raw_value = rows[json.dumps(["eth_call", params], sort_keys=True)]
            return decode_call(signature, outputs, raw_value)

    fake = SequentialFakeReader()
    assert pinned_parameters(fake, expected.block) == expected  # type: ignore[arg-type]
    assert fake.calls == 16

    # Error paths: reorg, invalid slot, non-Jovian flag, and reverting wave 1 on unverified/valid.
    class BadBlockReader:
        chain = expected.block.chain

        def pin_block(self, number):
            return expected.block.model_copy(update={"hash": "0x" + "00" * 32})

    with pytest.raises(DataError, match="no longer canonical"):
        pinned_parameters(BadBlockReader(), expected.block)  # type: ignore[arg-type]

    def run_mutated(mutate_rows, *, revert_calls=False):
        mutated = dict(rows)
        mutate_rows(mutated)

        def answer_mutated(item):
            if revert_calls and item["method"] == "eth_call":
                return {
                    "jsonrpc": "2.0",
                    "id": item["id"],
                    "error": {"code": 3, "message": "execution reverted"},
                }
            result = mutated[json.dumps([item["method"], item["params"]], sort_keys=True)]
            return {"jsonrpc": "2.0", "id": item["id"], "result": result}

        def respond_mutated(request):
            body = json.loads(request.content)
            if isinstance(body, list):
                return httpx.Response(200, json=[answer_mutated(i) for i in body])
            return httpx.Response(200, json=answer_mutated(body))

        with httpx.Client(transport=httpx.MockTransport(respond_mutated)) as c:
            r = EthereumReader(expected.block.chain, "https://archive.invalid", client=c)
            return read_parameters(r, expected.block)

    # Invalid implementation slot (non-zero upper bytes).
    selector = {"blockHash": expected.block.hash, "requireCanonical": True}
    slot_key = json.dumps(
        ["eth_getStorageAt", [GAS_PRICE_ORACLE, IMPLEMENTATION_SLOT, selector]], sort_keys=True
    )
    with pytest.raises(DataError, match="invalid OP fee implementation slot"):
        run_mutated(lambda m: m.__setitem__(slot_key, "0x" + "ff" * 32))

    # Non-Jovian contract where eth_call reverts still fails closed with unsupported_fee_revision.
    code_key = json.dumps(["eth_getCode", [GAS_PRICE_ORACLE, selector]], sort_keys=True)
    with pytest.raises(DataError, match="unverified OP fee contract revision"):
        run_mutated(lambda m: m.__setitem__(code_key, "0x00"), revert_calls=True)

    # Verified contract where eth_call unexpectedly reverts propagates Reverted.
    with pytest.raises(ethereum.Reverted):
        run_mutated(lambda _m: None, revert_calls=True)

    # Valid code hashes but non-Jovian flag returns False.
    from almanak.gateway.ethereum import encode_call

    jovian_key = json.dumps(
        ["eth_call", [encode_call(GAS_PRICE_ORACLE, "isJovian()"), selector]], sort_keys=True
    )
    with pytest.raises(DataError, match="requires verified Jovian"):
        run_mutated(lambda m: m.__setitem__(jovian_key, "0x" + "00" * 32))


def test_evm_revision_read_matching_code_memoizes_in_request_scope():
    from almanak.connectors.evm_revision import read_code, read_matching_code
    from almanak.gateway.request_scope import request_scope

    code_bytes = bytes.fromhex("6000600055" + "00" * 32)
    code_hex = "0x" + code_bytes.hex()
    expected = {
        "runtime_length": len(code_bytes),
        "immutables": {"slot": [{"start": 5, "length": 32}]},
        "normalized_code_hash": "0x" + keccak(code_bytes).hex(),
    }
    other_expected = {
        "runtime_length": len(code_bytes),
        "immutables": {},
        "normalized_code_hash": "0x" + keccak(code_bytes).hex(),
    }
    chain = FakeChain(START + 2)
    code_calls = []
    answer_code = [code_hex]

    def respond(request):
        body = json.loads(request.content)
        method, params = body["method"], body["params"]
        if method == "eth_getCode":
            code_calls.append((params[0], params[1]["blockHash"]))
            result = answer_code[0]
        else:
            result = chain.result(method, params)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)
        block1 = reader.pin_block(START + 1)
        addr_a = "0x" + "aa" * 20
        addr_b = "0x" + "bb" * 20
        with request_scope():
            vals1, id1 = read_code(reader, addr_a, block1, expected, "pool")
            vals1["slot"] = 999  # Mutating returned dict must not corrupt memo.
            vals2, id2 = read_code(reader, addr_a, block1, expected, "pool")
            _, vals3, id3 = read_matching_code(reader, addr_a, block1, (("pool", expected),))
            assert vals2 == {"slot": 0} and vals3 == {"slot": 0}
            assert id1 == id2 == id3
            assert len(code_calls) == 1

            # Different revision spec (same role name) or address misses memo cleanly.
            read_code(reader, addr_a, block1, other_expected, "pool")
            read_code(reader, addr_b, block1, expected, "pool")
            assert len(code_calls) == 3

            # Pinning a different block still enforces block_mismatch even for a memoized block.
            block2 = reader.pin_block(START + 2)
            with pytest.raises(DataError, match="pinned block"):
                read_code(reader, addr_a, block1, expected, "pool")
            read_code(reader, addr_a, block2, expected, "pool")
            assert len(code_calls) == 4

            # Failures are never cached.
            answer_code[0] = "0x00"
            addr_c = "0x" + "cc" * 20
            with pytest.raises(DataError, match="runtime length"):
                read_code(reader, addr_c, block2, expected, "pool")
            answer_code[0] = code_hex
            read_code(reader, addr_c, block2, expected, "pool")
            assert len(code_calls) == 6
    finally:
        client.close()


def test_ethereum_reader_batch_calls_encodes_decodes_and_enforces_pinning():
    from eth_abi import encode

    from almanak.gateway.ethereum import EthCall
    from almanak.gateway.request_scope import request_scope

    chain = FakeChain(START + 2)
    target = "0x" + "11" * 20
    batch_sizes: list[int] = []
    responses = {
        "0x" + keccak(text="balanceOf(address)")[:4].hex(): "0x" + encode(["uint256"], [123]).hex(),
        "0x" + keccak(text="version()")[:4].hex(): "0x" + encode(["string"], ["1.6.0"]).hex(),
        "0x" + keccak(text="allowance(address,address,address)")[:4].hex(): "0x"
        + encode(["uint160", "uint48", "uint48"], [500, 1_700_000_000, 3]).hex(),
    }

    def answer(item):
        method, params = item["method"], item["params"]
        if method == "eth_call":
            selector = params[0]["data"][:10]
            result = responses[selector]
        else:
            result = chain.result(method, params)
        return {"jsonrpc": "2.0", "id": item["id"], "result": result}

    def respond(request):
        body = json.loads(request.content)
        if isinstance(body, list):
            batch_sizes.append(len(body))
            return httpx.Response(200, json=[answer(i) for i in body])
        return httpx.Response(200, json=answer(body))

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)
        block = reader.pin_block(START + 1)
        assert reader.batch_calls([], block) == []
        calls = [
            EthCall(target, "balanceOf(address)", ("address",), (target,)),
            EthCall(target, "version()", outputs=("string",)),
            EthCall(
                target,
                "allowance(address,address,address)",
                ("address", "address", "address"),
                (target, target, target),
                ("uint160", "uint48", "uint48"),
            ),
        ]
        with request_scope() as scope:
            decoded = reader.batch_calls(calls, block)
        assert decoded == [(123,), ("1.6.0",), (500, 1_700_000_000, 3)]
        assert batch_sizes == [3] and scope.round_trips == 1

        # Unpinned block and chain mismatch fail closed.
        other_block = block.model_copy(update={"number": START + 2, "hash": "0x" + "99" * 32})
        with pytest.raises(DataError, match="pin this block"):
            reader.batch_calls(calls, other_block)
        other_chain = Chain(chain_id=ChainId("eip155:8453"), environment="mainnet")
        with pytest.raises(DataError, match="another chain"):
            reader.batch_calls(calls, block.model_copy(update={"chain": other_chain}))

        # Malformed ABI return fails closed as DataError("abi", ...).
        responses["0x" + keccak(text="version()")[:4].hex()] = "0x1234"
        with pytest.raises(DataError, match="invalid ABI response") as refused:
            reader.batch_calls(calls, block)
        assert refused.value.kind == "abi"
    finally:
        client.close()


def test_v3_and_v4_account_state_batch_balances_and_allowances_into_one_round_trip():
    from eth_abi import encode

    from almanak.caip import AssetType
    from almanak.connectors.uniswap_v4 import observations as v4_obs
    from almanak.connectors.uniswap_v4.state import Allowance as V4Allowance
    from almanak.connectors.v3_pool_observations import Observations as V3Observations
    from almanak.connectors.v3_pool_positions import Allowance as V3Allowance
    from almanak.gateway.request_scope import request_scope
    from almanak.models import Account, AssetAmount

    chain = FakeChain(START + 1)
    token0 = AssetType("eip155:1/erc20:0x" + "11" * 20)
    token1 = AssetType("eip155:1/erc20:0x" + "22" * 20)
    fund = Account(chain=MAINNET, address="0x" + "aa" * 20)
    submitter = Account(chain=MAINNET, address="0x" + "bb" * 20)
    router = "0x" + "33" * 20
    manager = "0x" + "44" * 20
    permit2 = "0x" + "55" * 20

    bal_sel = "0x" + keccak(text="balanceOf(address)")[:4].hex()
    erc20_allow_sel = "0x" + keccak(text="allowance(address,address)")[:4].hex()
    permit2_sel = "0x" + keccak(text="allowance(address,address,address)")[:4].hex()

    def eval_call(to, data):
        sel = data[:10]
        if sel == bal_sel:
            return "0x" + encode(["uint256"], [100 if to == token0.reference else 200]).hex()
        if sel == erc20_allow_sel:
            spender = "0x" + data[-40:]
            amount = {router: 10, manager: 20, permit2: 30}[spender]
            if to == token1.reference:
                amount += 1000
            return "0x" + encode(["uint256"], [amount]).hex()
        if sel == permit2_sel:
            token_addr = "0x" + data[10 + 64 + 24 : 10 + 128]
            spender = "0x" + data[-40:]
            base = 100 if token_addr == token0.reference else 200
            extra = 1 if spender == router else 2
            return "0x" + encode(["uint160", "uint48", "uint48"], [base + extra, 9999, extra]).hex()
        raise AssertionError((to, data))

    batch_sizes: list[int] = []

    def answer(item):
        method, params = item["method"], item["params"]
        if method == "eth_getBalance":
            result = hex(777)
        elif method == "eth_call":
            result = eval_call(params[0]["to"], params[0]["data"])
        else:
            result = chain.result(method, params)
        return {"jsonrpc": "2.0", "id": item["id"], "result": result}

    def respond(request):
        body = json.loads(request.content)
        if isinstance(body, list):
            batch_sizes.append(len(body))
            return httpx.Response(200, json=[answer(i) for i in body])
        return httpx.Response(200, json=answer(body))

    class FakeSequentialReader:
        def __init__(self):
            self.calls = 0

        def _rpc(self, method, params):
            self.calls += 1
            assert method == "eth_getBalance"
            return hex(777)

        def call(self, to, signature, block, *, inputs=(), args=(), outputs=("uint256",)):
            from almanak.gateway.ethereum import decode_call, encode_call

            self.calls += 1
            payload = encode_call(to, signature, inputs, args)
            return decode_call(signature, outputs, eval_call(payload["to"], payload["data"]))

    from almanak.connectors import v3_pool_reader

    v3_obs = V3Observations(
        snapshot_type=SimpleNamespace,  # type: ignore[arg-type]
        ownership_type=SimpleNamespace,  # type: ignore[arg-type]
        quote_type=SimpleNamespace,  # type: ignore[arg-type]
        reads=v3_pool_reader,
        verify_periphery=lambda *_: None,
    )
    target = SimpleNamespace(
        assets=(token0, token1),
        fund=fund,
        contracts=SimpleNamespace(router=router, position_manager=manager, permit2=permit2),
    )

    client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        reader = EthereumReader(MAINNET, "https://fixture.invalid", client=client)
        block = reader.pin_block(START + 1)

        # V3: 1 batch of 7 calls instead of 7 sequential round trips.
        with request_scope() as v3_scope:
            v3_batched = v3_obs.account_state(reader, target, submitter, block)
        assert v3_scope.round_trips == 1 and batch_sizes == [7]
        fake_v3 = FakeSequentialReader()
        v3_seq = v3_obs.account_state(fake_v3, target, submitter, block)
        assert fake_v3.calls == 7
        assert v3_batched == v3_seq
        assert v3_batched == (
            777,
            (AssetAmount(asset=token0, amount=100), AssetAmount(asset=token1, amount=200)),
            (
                V3Allowance(asset=token0, spender=router, amount=10),
                V3Allowance(asset=token0, spender=manager, amount=20),
                V3Allowance(asset=token1, spender=router, amount=1010),
                V3Allowance(asset=token1, spender=manager, amount=1020),
            ),
        )

        # V4: 1 batch of 9 calls instead of 9 sequential round trips.
        batch_sizes.clear()
        with request_scope() as v4_scope:
            v4_batched = v4_obs.account_state(reader, target, submitter, block)
        assert v4_scope.round_trips == 1 and batch_sizes == [9]
        fake_v4 = FakeSequentialReader()
        v4_seq = v4_obs.account_state(fake_v4, target, submitter, block)
        assert fake_v4.calls == 9
        assert v4_batched == v4_seq
        assert v4_batched == (
            777,
            AssetAmount(asset=token0, amount=100),
            AssetAmount(asset=token1, amount=200),
            (
                V4Allowance(asset=token0, spender=permit2, amount=30),
                V4Allowance(asset=token0, spender=router, amount=101, expiration=9999, nonce=1),
                V4Allowance(asset=token0, spender=manager, amount=102, expiration=9999, nonce=2),
                V4Allowance(asset=token1, spender=permit2, amount=1030),
                V4Allowance(asset=token1, spender=router, amount=201, expiration=9999, nonce=1),
                V4Allowance(asset=token1, spender=manager, amount=202, expiration=9999, nonce=2),
            ),
        )
    finally:
        client.close()
