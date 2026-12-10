"""Bounded streaming reads for untrusted HTTP response bodies."""

import json
import zlib
from typing import Any

import httpx

MAX_RESPONSE_BYTES = 4 * 1024 * 1024
CHUNK_BYTES = 16_384
SUPPORTED_ACCEPT_ENCODING = "gzip, deflate"


class ResponseTooLarge(ValueError):
    """The HTTP response body exceeded its byte cap."""


def declared_too_large(response: httpx.Response, limit: int) -> bool:
    header = response.headers.get("content-length")
    if header is None:
        return False
    try:
        return int(header) > limit
    except ValueError:
        return False


def _content_encodings(response: httpx.Response) -> list[str]:
    raw = response.headers.get("content-encoding", "")
    return [
        token for part in raw.split(",") if (token := part.strip().lower()) and token != "identity"
    ]


def _read_raw(response: httpx.Response, cap: int) -> bytes:
    chunks = bytearray()
    for chunk in response.iter_raw(CHUNK_BYTES):
        if len(chunks) + len(chunk) > cap:
            raise ResponseTooLarge(f"response exceeds {cap} bytes")
        chunks.extend(chunk)
    return bytes(chunks)


def _decompress_into(decompressor, data: bytes, chunks: bytearray, cap: int) -> None:
    remaining = cap - len(chunks)
    piece = decompressor.decompress(data, remaining + 1)
    if len(piece) > remaining or decompressor.unconsumed_tail:
        raise ResponseTooLarge(f"response exceeds {cap} bytes")
    chunks.extend(piece)


def _read_zlib(response: httpx.Response, encoding: str, cap: int) -> bytes:
    is_gzip = encoding in ("gzip", "x-gzip")
    wbits = 16 + zlib.MAX_WBITS if is_gzip else zlib.MAX_WBITS
    decompressor = zlib.decompressobj(wbits)
    chunks = bytearray()
    raw_cap = cap * 2 + 1024
    raw_seen = 0
    first_chunk = True
    try:
        for raw in response.iter_raw(CHUNK_BYTES):
            raw_seen += len(raw)
            if raw_seen > raw_cap:
                raise ResponseTooLarge(f"response exceeds {cap} bytes")
            pending = raw
            if first_chunk and not is_gzip:
                first_chunk = False
                try:
                    _decompress_into(decompressor, pending, chunks, cap)
                    continue
                except zlib.error:
                    decompressor = zlib.decompressobj(-zlib.MAX_WBITS)
            first_chunk = False
            while pending:
                _decompress_into(decompressor, pending, chunks, cap)
                if is_gzip and decompressor.eof:
                    pending = decompressor.unused_data
                    if pending:
                        decompressor = zlib.decompressobj(wbits)
                else:
                    break
        remaining = cap - len(chunks)
        tail = decompressor.flush(remaining + 1)
        if len(tail) > remaining:
            raise ResponseTooLarge(f"response exceeds {cap} bytes")
        chunks.extend(tail)
    except zlib.error:
        raise httpx.DecodingError("corrupt compressed response") from None
    return bytes(chunks)


def read_bounded(response: httpx.Response, limit: int | None = None) -> bytes:
    """Read an httpx response body up to `limit` bytes, stopping early past the cap."""
    cap = MAX_RESPONSE_BYTES if limit is None else limit
    encodings = _content_encodings(response)
    if not encodings and declared_too_large(response, cap):
        raise ResponseTooLarge(f"response exceeds {cap} bytes")
    if response.is_stream_consumed:
        content = response.content
        if len(content) > cap:
            raise ResponseTooLarge(f"response exceeds {cap} bytes")
        return content
    if not encodings:
        return _read_raw(response, cap)
    if len(encodings) == 1 and encodings[0] in ("gzip", "x-gzip", "deflate"):
        return _read_zlib(response, encodings[0], cap)
    raise httpx.DecodingError(f"unsupported content-encoding: {', '.join(encodings)}")


def read_json(
    response: httpx.Response,
    limit: int | None = None,
    **json_kwargs: Any,
) -> Any:
    """Read a bounded response body and decode it as JSON."""
    return json.loads(read_bounded(response, limit), **json_kwargs)
