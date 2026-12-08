"""Packing many Kafka messages into one SQS message.

Darwin sends a lot of small messages. Sending each one to SQS would mean
paying for millions of requests and Lambda invocations a month, so the
ingestor groups them, gzips the group and sends it as a single SQS message.

Body format::

    {"v": 1, "enc": "gzip+b64", "n": <count>, "data": "<base64>"}

``data`` decodes to a JSON list of ``{"p": partition, "o": offset,
"ts": kafka timestamp ms, "v": raw value as text}``.
"""

from __future__ import annotations

import base64
import gzip
import json
from typing import Any

# SQS allows 256 KiB per message. Leave room for the JSON wrapper.
MAX_SQS_BODY = 240_000


def pack_batch(messages: list[dict[str, Any]]) -> list[str]:
    """Return one or more SQS bodies holding all ``messages``.

    Splits in half until every body fits, so a burst of large schedule
    messages still goes through.
    """
    if not messages:
        return []
    body = _encode(messages)
    if len(body) <= MAX_SQS_BODY:
        return [body]
    if len(messages) == 1:
        raise ValueError("single Kafka message too large for SQS even after gzip")
    mid = len(messages) // 2
    return pack_batch(messages[:mid]) + pack_batch(messages[mid:])


def _encode(messages: list[dict[str, Any]]) -> str:
    raw = json.dumps(messages, separators=(",", ":")).encode()
    data = base64.b64encode(gzip.compress(raw, compresslevel=6)).decode()
    return json.dumps({"v": 1, "enc": "gzip+b64", "n": len(messages), "data": data})


def unpack_batch(body: str) -> list[dict[str, Any]]:
    wrapper = json.loads(body)
    if wrapper.get("enc") != "gzip+b64":
        raise ValueError(f"unknown batch encoding: {wrapper.get('enc')!r}")
    return json.loads(gzip.decompress(base64.b64decode(wrapper["data"])))
