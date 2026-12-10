"""Bounded streaming HTTP body reads stop early past their byte cap."""

import gzip
import tracemalloc
import zlib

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


class ChunkedBytes(httpx.SyncByteStream):
    def __init__(self, data: bytes, chunk_size: int = 1024):
        self.data = data
        self.chunk_size = chunk_size

    def __iter__(self):
        for offset in range(0, len(self.data), self.chunk_size):
            yield self.data[offset : offset + self.chunk_size]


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


def test_gzip_bomb_stops_before_allocating_full_decoded_body():
    # ~8 KiB of compressed zeros expands to 8 MiB if decompressed unboundedly.
    bomb = gzip.compress(b"\x00" * (8 * 1024 * 1024))
    assert len(bomb) < 16_384
    transport = httpx.MockTransport(
        lambda _: httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            stream=ChunkedBytes(bomb, chunk_size=4096),
        )
    )
    tracemalloc.start()
    try:
        with httpx.Client(transport=transport) as client:
            with client.stream("GET", "https://example.invalid") as response:
                tracemalloc.reset_peak()
                with pytest.raises(ResponseTooLarge, match="exceeds 4096 bytes"):
                    read_bounded(response, limit=4096)
                _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 512 * 1024


def test_compressed_streaming_decodes_gzip_multimember_and_deflate_variants():
    payload = b'{"status":"ok","items":[1,2,3]}'
    gzipped = gzip.compress(payload[:12]) + gzip.compress(payload[12:])
    zlib_deflated = zlib.compress(payload)
    raw_compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
    raw_deflated = raw_compressor.compress(payload) + raw_compressor.flush()

    for encoding, body in (
        ("gzip", gzipped),
        ("deflate", zlib_deflated),
        ("deflate", raw_deflated),
    ):
        transport = httpx.MockTransport(
            lambda _, enc=encoding, data=body: httpx.Response(
                200,
                headers={"Content-Encoding": enc},
                stream=ChunkedBytes(data, chunk_size=8),
            )
        )
        with httpx.Client(transport=transport) as client:
            with client.stream("GET", "https://example.invalid") as response:
                assert read_json(response, limit=len(payload)) == {
                    "status": "ok",
                    "items": [1, 2, 3],
                }


def test_corrupt_unsupported_and_oversized_raw_compressed_streams_fail_closed():
    bad_gzip = httpx.MockTransport(
        lambda _: httpx.Response(
            200, headers={"Content-Encoding": "gzip"}, stream=ChunkedBytes(b"not-gzip-data")
        )
    )
    with httpx.Client(transport=bad_gzip) as client:
        with client.stream("GET", "https://example.invalid") as response:
            with pytest.raises(httpx.DecodingError, match="corrupt compressed response"):
                read_bounded(response, limit=1024)

    unsupported = httpx.MockTransport(
        lambda _: httpx.Response(
            200, headers={"Content-Encoding": "br"}, stream=ChunkedBytes(b"abcd")
        )
    )
    with httpx.Client(transport=unsupported) as client:
        with client.stream("GET", "https://example.invalid") as response:
            with pytest.raises(httpx.DecodingError, match="unsupported content-encoding"):
                read_bounded(response, limit=1024)

    huge_raw = httpx.MockTransport(
        lambda _: httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            stream=CountingStream(b"\x00" * 4096, 10),
        )
    )
    with httpx.Client(transport=huge_raw) as client:
        with client.stream("GET", "https://example.invalid") as response:
            with pytest.raises(ResponseTooLarge):
                read_bounded(response, limit=100)
