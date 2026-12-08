"""SQS-triggered Lambda that processes batches of Darwin messages.

Each SQS message is one batch from the ingestor (see ``batching.py``). For
every Darwin message in it we:

1. send a history record to Firehose (lands in S3, kept for good)
2. merge train status into DynamoDB (latest state per RID, plus a station
   index for departure boards)
3. publish a small set of change events to EventBridge (cancellations and
   big delays) so other systems can react without polling

Updates for the same RID within one invocation are merged first, so a busy
train costs one DynamoDB write per batch rather than one per message. This
is the main thing keeping the bill down.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import defaultdict
from typing import Any

import boto3

from rail_data.batching import unpack_batch
from rail_data.darwin import ServiceUpdate, decode_envelope, extract_updates, message_types

log = logging.getLogger()
log.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

TABLE_NAME = os.environ.get("TABLE_NAME", "")
FIREHOSE_STREAM = os.environ.get("FIREHOSE_STREAM", "")
EVENT_BUS = os.environ.get("EVENT_BUS", "")
STATION_INDEX = os.environ.get("STATION_INDEX", "true").lower() == "true"
DELAY_EVENT_MINUTES = int(os.environ.get("DELAY_EVENT_MINUTES", "15"))
TTL_DAYS = int(os.environ.get("TTL_DAYS", "3"))

# Keep UpdateExpressions well under DynamoDB's 4 KB limit.
LOCATIONS_PER_UPDATE = 20
FIREHOSE_MAX_RECORDS = 500
FIREHOSE_MAX_BYTES = 3_500_000
FIREHOSE_RECORD_BYTES = 900_000

_dynamodb = None
_firehose = None
_events = None


def _clients():
    global _dynamodb, _firehose, _events
    if _dynamodb is None:
        _dynamodb = boto3.client("dynamodb")
        _firehose = boto3.client("firehose")
        _events = boto3.client("events")
    return _dynamodb, _firehose, _events


# --------------------------------------------------------------------------- #
# Handler
# --------------------------------------------------------------------------- #


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    dynamodb, firehose, events = _clients()
    failures: list[dict[str, str]] = []

    for record in event.get("Records", []):
        if failures:
            # FIFO queue: once one batch fails, hand back everything after it
            # too, otherwise newer updates could land before older ones.
            failures.append({"itemIdentifier": record["messageId"]})
            continue
        try:
            process_batch(record["body"], dynamodb, firehose, events)
        except Exception:  # noqa: BLE001
            log.exception("failed to process SQS message %s", record.get("messageId"))
            failures.append({"itemIdentifier": record["messageId"]})

    # Partial batch response: only the failed SQS messages are retried.
    return {"batchItemFailures": failures}


def process_batch(body: str, dynamodb, firehose, events) -> None:
    messages = unpack_batch(body)
    history: list[bytes] = []
    updates: list[ServiceUpdate] = []
    parse_errors = 0

    for msg in messages:
        try:
            pport = decode_envelope(msg["v"])
        except Exception:  # noqa: BLE001
            parse_errors += 1
            # Keep the raw value so nothing is lost; it can be reprocessed later.
            history.append(_history_line(msg, None, [], []))
            continue
        msg_updates = extract_updates(pport)
        updates.extend(msg_updates)
        history.append(
            _history_line(msg, pport, message_types(pport), sorted({u.rid for u in msg_updates}))
        )

    if parse_errors:
        log.warning("%d of %d messages could not be parsed", parse_errors, len(messages))

    if FIREHOSE_STREAM:
        send_history(firehose, history)

    merged = merge_updates(updates)
    if TABLE_NAME:
        write_latest(dynamodb, merged)
    if EVENT_BUS:
        publish_events(events, merged)

    log.info(
        "batch done: messages=%d services=%d parse_errors=%d",
        len(messages),
        len(merged),
        parse_errors,
    )


# --------------------------------------------------------------------------- #
# History (Firehose -> S3)
# --------------------------------------------------------------------------- #


def _history_line(msg: dict[str, Any], pport, types: list[str], rids: list[str]) -> bytes:
    received_ms = msg.get("ts") or int(time.time() * 1000)
    line = {
        "received_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(received_ms / 1000)),
        "kafka_partition": msg.get("p"),
        "kafka_offset": msg.get("o"),
        "message_ts": pport.get("ts") if isinstance(pport, dict) else None,
        "types": types,
        "rids": rids,
        "parsed": pport is not None,
        # Stored as a string so Athena doesn't need a schema for every
        # Darwin element. Use json_extract() to dig in.
        "payload": json.dumps(pport, separators=(",", ":")) if pport is not None else msg["v"],
    }
    return (json.dumps(line, separators=(",", ":")) + "\n").encode()


def send_history(firehose, lines: list[bytes]) -> None:
    """Send newline-delimited JSON to Firehose.

    Firehose bills each record rounded up to 5 KB, so lines are packed into
    records of up to ~900 KB instead of one record per Darwin message. The
    output in S3 is the same: one JSON object per line.
    """
    records: list[dict[str, bytes]] = []
    current = bytearray()
    for line in lines:
        if current and len(current) + len(line) > FIREHOSE_RECORD_BYTES:
            records.append({"Data": bytes(current)})
            current = bytearray()
        current.extend(line)
    if current:
        records.append({"Data": bytes(current)})

    chunk: list[dict[str, bytes]] = []
    size = 0
    for rec in records:
        if chunk and (
            len(chunk) >= FIREHOSE_MAX_RECORDS or size + len(rec["Data"]) > FIREHOSE_MAX_BYTES
        ):
            _put_firehose(firehose, chunk)
            chunk, size = [], 0
        chunk.append(rec)
        size += len(rec["Data"])
    if chunk:
        _put_firehose(firehose, chunk)


def _put_firehose(firehose, records: list[dict[str, bytes]], attempt: int = 0) -> None:
    resp = firehose.put_record_batch(DeliveryStreamName=FIREHOSE_STREAM, Records=records)
    if resp.get("FailedPutCount"):
        retry = [
            r
            for r, res in zip(records, resp["RequestResponses"], strict=True)
            if res.get("ErrorCode")
        ]
        if attempt >= 3:
            raise RuntimeError(f"firehose rejected {len(retry)} records after retries")
        time.sleep(0.2 * (2**attempt))
        _put_firehose(firehose, retry, attempt + 1)


# --------------------------------------------------------------------------- #
# Latest state (DynamoDB)
# --------------------------------------------------------------------------- #


def merge_updates(updates: list[ServiceUpdate]) -> dict[str, ServiceUpdate]:
    """Merge many updates per RID into one, later values winning."""
    merged: dict[str, ServiceUpdate] = {}
    locs: dict[str, dict[str, Any]] = defaultdict(dict)
    for upd in updates:
        cur = merged.get(upd.rid)
        if cur is None:
            cur = ServiceUpdate(rid=upd.rid, kind=upd.kind)
            merged[upd.rid] = cur
        for attr in (
            "uid",
            "ssd",
            "toc",
            "train_id",
            "cancelled",
            "cancel_reason",
            "late_reason",
            "origin",
            "destination",
        ):
            val = getattr(upd, attr)
            if val is not None:
                setattr(cur, attr, val)
        if upd.kind == "schedule":
            cur.kind = "schedule"
        for loc in upd.locations:
            prev = locs[upd.rid].get(loc.key)
            if prev is not None:
                # Keep fields the new update doesn't mention (e.g. the
                # schedule knows pta/ptd, the TS knows et/at).
                for f in ("wta", "wtd", "wtp", "pta", "ptd", "et", "at", "plat"):
                    if getattr(loc, f) is None:
                        setattr(loc, f, getattr(prev, f))
                loc.cancelled = loc.cancelled or prev.cancelled
            locs[upd.rid][loc.key] = loc
    for rid, upd in merged.items():
        upd.locations = list(locs[rid].values())
    return merged


def _ttl() -> int:
    return int(time.time()) + TTL_DAYS * 86400


def _attr(value: Any) -> dict[str, Any]:
    """Python value -> DynamoDB attribute value."""
    if value is None:
        return {"NULL": True}
    if isinstance(value, bool):
        return {"BOOL": value}
    if isinstance(value, (int, float)):
        return {"N": str(value)}
    if isinstance(value, dict):
        return {"M": {k: _attr(v) for k, v in value.items()}}
    if isinstance(value, list):
        return {"L": [_attr(v) for v in value]}
    return {"S": str(value)}


def write_latest(dynamodb, merged: dict[str, ServiceUpdate]) -> None:
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    for upd in merged.values():
        service_fields = {
            "uid": upd.uid,
            "ssd": upd.ssd,
            "toc": upd.toc,
            "train_id": upd.train_id,
            "cancelled": upd.cancelled,
            "cancel_reason": upd.cancel_reason,
            "late_reason": upd.late_reason,
            "origin": upd.origin,
            "destination": upd.destination,
        }
        service_fields = {k: v for k, v in service_fields.items() if v is not None}

        locations = upd.locations or [None]
        for i in range(0, len(locations), LOCATIONS_PER_UPDATE):
            chunk = [l for l in locations[i : i + LOCATIONS_PER_UPDATE] if l is not None]
            _update_service(dynamodb, upd.rid, service_fields if i == 0 else {}, chunk, now)

        if STATION_INDEX:
            for loc in upd.locations:
                if loc.is_public and upd.ssd:
                    _update_station(dynamodb, upd, loc, now)


def _update_service(dynamodb, rid, fields, locations, now) -> None:
    names: dict[str, str] = {}
    values: dict[str, Any] = {":u": _attr(now), ":ttl": _attr(_ttl())}
    sets = ["updated_at = :u", "#ttl = :ttl"]
    names["#ttl"] = "ttl"
    for n, (k, v) in enumerate(fields.items()):
        names[f"#f{n}"] = k
        values[f":f{n}"] = _attr(v)
        sets.append(f"#f{n} = :f{n}")
    for n, loc in enumerate(locations):
        names[f"#l{n}"] = f"L_{loc.key}"
        values[f":l{n}"] = _attr(loc.to_item())
        sets.append(f"#l{n} = :l{n}")
    dynamodb.update_item(
        TableName=TABLE_NAME,
        Key={"pk": {"S": f"SVC#{rid}"}, "sk": {"S": "LATEST"}},
        UpdateExpression="SET " + ", ".join(sets),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


def _update_station(dynamodb, upd: ServiceUpdate, loc, now) -> None:
    item = loc.to_item()
    item.update(
        {
            "rid": upd.rid,
            "uid": upd.uid,
            "toc": upd.toc,
            "origin": upd.origin,
            "destination": upd.destination,
            "service_cancelled": upd.cancelled,
        }
    )
    item = {k: v for k, v in item.items() if v is not None}
    names = {"#ttl": "ttl"}
    values: dict[str, Any] = {":u": _attr(now), ":ttl": _attr(_ttl())}
    sets = ["updated_at = :u", "#ttl = :ttl"]
    for n, (k, v) in enumerate(item.items()):
        names[f"#a{n}"] = k
        values[f":a{n}"] = _attr(v)
        sets.append(f"#a{n} = :a{n}")
    sort_time = (loc.ptd or loc.pta or "").zfill(5)
    dynamodb.update_item(
        TableName=TABLE_NAME,
        Key={
            "pk": {"S": f"STN#{loc.tpl}#{upd.ssd}"},
            "sk": {"S": f"{sort_time}#{upd.rid}"},
        },
        UpdateExpression="SET " + ", ".join(sets),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


# --------------------------------------------------------------------------- #
# Change events (EventBridge)
# --------------------------------------------------------------------------- #


def build_events(merged: dict[str, ServiceUpdate]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for upd in merged.values():
        if upd.cancelled:
            out.append(
                {
                    "detail-type": "ServiceCancelled",
                    "detail": {
                        "rid": upd.rid,
                        "uid": upd.uid,
                        "ssd": upd.ssd,
                        "toc": upd.toc,
                        "reason": upd.cancel_reason,
                    },
                }
            )
        for loc in upd.locations:
            # Only actual times, so we fire once per real event rather than
            # every time the forecast wobbles.
            if loc.at and loc.delay is not None and loc.delay >= DELAY_EVENT_MINUTES:
                out.append(
                    {
                        "detail-type": "ServiceDelayed",
                        "detail": {
                            "rid": upd.rid,
                            "uid": upd.uid,
                            "ssd": upd.ssd,
                            "tpl": loc.tpl,
                            "planned": loc.planned,
                            "actual": loc.at,
                            "delay_minutes": loc.delay,
                            "reason": upd.late_reason,
                        },
                    }
                )
    return out


def publish_events(events, merged: dict[str, ServiceUpdate]) -> None:
    entries = [
        {
            "Source": "rail-data-service",
            "DetailType": e["detail-type"],
            "Detail": json.dumps(e["detail"]),
            "EventBusName": EVENT_BUS,
        }
        for e in build_events(merged)
    ]
    for i in range(0, len(entries), 10):
        resp = events.put_events(Entries=entries[i : i + 10])
        if resp.get("FailedEntryCount"):
            # Events are best-effort; the history in S3 is the source of truth.
            log.warning("eventbridge dropped %d events", resp["FailedEntryCount"])
