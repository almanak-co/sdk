"""Bounded streaming reads for untrusted HTTP response bodies."""

import json
from typing import Any

import httpx

MAX_RESPONSE_BYTES = 4 * 1024 * 1024
CHUNK_BYTES = 16_384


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


def read_bounded(response: httpx.Response, limit: int | None = None) -> bytes:
    """Read an httpx response body up to `limit` bytes, stopping early past the cap."""
    cap = MAX_RESPONSE_BYTES if limit is None else limit
    if declared_too_large(response, cap):
        raise ResponseTooLarge(f"response exceeds {cap} bytes")
    if response.is_stream_consumed:
        content = response.content
        if len(content) > cap:
            raise ResponseTooLarge(f"response exceeds {cap} bytes")
        return content
    chunks = bytearray()
    for chunk in response.iter_bytes(CHUNK_BYTES):
        if len(chunks) + len(chunk) > cap:
            raise ResponseTooLarge(f"response exceeds {cap} bytes")
        chunks.extend(chunk)
    return bytes(chunks)


def read_json(
    response: httpx.Response,
    limit: int | None = None,
    **json_kwargs: Any,
) -> Any:
    """Read a bounded response body and decode it as JSON."""
    return json.loads(read_bounded(response, limit), **json_kwargs)
