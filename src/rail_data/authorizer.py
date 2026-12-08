"""Lambda authorizer for the HTTP API.

Callers send ``x-api-key: <key>``. We compare the SHA-256 of the key with the
hashes stored in an SSM parameter (StringList), so the real keys are never
kept in AWS. Each hash can carry a client name: ``soros:3f2a...``.

API Gateway caches the result per key for 5 minutes, and we cache the SSM
read for the same time, so this costs almost nothing per request.

Add a client::

    python -c "import hashlib,secrets; k=secrets.token_urlsafe(32); \
print(k); print(hashlib.sha256(k.encode()).hexdigest())"

then append ``name:<hash>`` to the parameter.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import time
from typing import Any

import boto3

PARAM_NAME = os.environ.get("API_KEYS_PARAM", "")
CACHE_SECONDS = 300

_ssm = None
_cache: dict[str, str] = {}
_cache_at = 0.0


def _load_keys() -> dict[str, str]:
    global _ssm, _cache, _cache_at
    if _cache and time.time() - _cache_at < CACHE_SECONDS:
        return _cache
    if _ssm is None:
        _ssm = boto3.client("ssm")
    value = _ssm.get_parameter(Name=PARAM_NAME, WithDecryption=True)["Parameter"]["Value"]
    _cache = parse_keys(value)
    _cache_at = time.time()
    return _cache


def parse_keys(value: str) -> dict[str, str]:
    """'soros:abc,grafana:def' -> {'abc': 'soros', 'def': 'grafana'}"""
    keys: dict[str, str] = {}
    for entry in value.split(","):
        entry = entry.strip()
        if not entry or entry == "none":
            continue
        name, _, digest = entry.rpartition(":")
        keys[digest.lower()] = name or "client"
    return keys


def check(key: str | None, keys: dict[str, str]) -> str | None:
    """Return the client name if the key is valid."""
    if not key:
        return None
    digest = hashlib.sha256(key.encode()).hexdigest()
    for known, name in keys.items():
        if hmac.compare_digest(known, digest):
            return name
    return None


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    client = check(headers.get("x-api-key"), _load_keys())
    return {"isAuthorized": client is not None, "context": {"client": client or ""}}
