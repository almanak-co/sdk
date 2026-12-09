"""Bounded streaming HTTP body reads stop early past their byte cap."""

import httpx
import pytest

from almanak.gateway.http_bounds import ResponseTooLarge, read_bounded, read_json


class CountingStream(httpx.SyncByteStream):
    def __init__(self, chunk: bytes, count: int):
        self.chunk = chunk
        self.count = count
        self.yielded = 0

    def __iter__(self):
        for _ in range(self.count):
            self.yielded += 1
            yield self.chunk


def test_stream_stops_early_when_body_exceeds_limit():
    stream = CountingStream(b"a" * 4096, 100)
    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    with httpx.Client(transport=transport) as client:
        with client.stream("GET", "https://example.invalid") as response:
            with pytest.raises(ResponseTooLarge, match="exceeds 10000 bytes"):
                read_bounded(response, limit=10_000)
    assert stream.yielded < 10


def test_content_length_past_limit_refuses_before_reading_stream():
    stream = CountingStream(b"a" * 1024, 10)
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, headers={"Content-Length": "999999"}, stream=stream)
    )
    with httpx.Client(transport=transport) as client:
        with client.stream("GET", "https://example.invalid") as response:
            with pytest.raises(ResponseTooLarge, match="exceeds 1024 bytes"):
                read_bounded(response, limit=1024)
    assert stream.yielded == 0


def test_exact_limit_and_consumed_responses_are_checked():
    ok = httpx.Response(200, content=b'{"ok":true}')
    assert read_json(ok, limit=len(ok.content)) == {"ok": True}
    with pytest.raises(ResponseTooLarge):
        read_bounded(ok, limit=len(ok.content) - 1)
    bad_header = httpx.Response(
        200, content=b'{"ok":1}', headers={"Content-Length": "not-a-number"}
    )
    assert read_json(bad_header, limit=64) == {"ok": 1}
