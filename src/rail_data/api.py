"""HTTP API (API Gateway HTTP API, payload format 2.0).

Routes (see openapi/v1.yaml):

    GET /v1/health
    GET /v1/services/{rid}
    GET /v1/stations/{code}/departures?date=YYYY-MM-DD&from=HH:MM&limit=N

``code`` can be a CRS code (e.g. ``KGX``) or a TIPLOC (e.g. ``KNGX``). CRS
codes are mapped to TIPLOCs using the reference data the timetable job loads.
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Any

import boto3

from rail_data.darwin import to_minutes

TABLE_NAME = os.environ.get("TABLE_NAME", "")
MAX_LIMIT = 100

_dynamodb = None


def _db():
    global _dynamodb
    if _dynamodb is None:
        _dynamodb = boto3.client("dynamodb")
    return _dynamodb


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    route = event.get("routeKey", "")
    params = event.get("pathParameters") or {}
    query = event.get("queryStringParameters") or {}
    try:
        if route == "GET /v1/health":
            return _ok({"status": "ok"})
        if route == "GET /v1/services/{rid}":
            return get_service(params.get("rid", ""))
        if route == "GET /v1/stations/{code}/departures":
            return get_departures(params.get("code", ""), query)
        return _error(404, "not_found", "route not found")
    except ValueError as exc:
        return _error(400, "bad_request", str(exc))


# --------------------------------------------------------------------------- #
# Services
# --------------------------------------------------------------------------- #


def get_service(rid: str) -> dict[str, Any]:
    if not re.fullmatch(r"\d{10,20}", rid):
        raise ValueError("rid must be the Darwin RID (digits)")
    resp = _db().get_item(
        TableName=TABLE_NAME,
        Key={"pk": {"S": f"SVC#{rid}"}, "sk": {"S": "LATEST"}},
    )
    item = resp.get("Item")
    if not item:
        return _error(404, "not_found", f"no data for rid {rid}")
    return _ok(service_from_item(rid, _plain(item)))


def service_from_item(rid: str, item: dict[str, Any]) -> dict[str, Any]:
    locations = [v for k, v in item.items() if k.startswith("L_")]
    start = None
    if item.get("origin"):
        start = next(
            (
                to_minutes(l.get("wtd") or l.get("wta"))
                for l in locations
                if l.get("tpl") == item["origin"]
            ),
            None,
        )

    def _order(loc: dict[str, Any]) -> int:
        mins = to_minutes(loc.get("wta") or loc.get("wtd") or loc.get("wtp")) or 0
        if start is not None and mins < start - 60:
            mins += 1440
        return mins

    locations.sort(key=_order)
    return {
        "rid": rid,
        "uid": item.get("uid"),
        "ssd": item.get("ssd"),
        "toc": item.get("toc"),
        "trainId": item.get("train_id"),
        "origin": item.get("origin"),
        "destination": item.get("destination"),
        "cancelled": bool(item.get("cancelled", False)),
        "cancelReason": item.get("cancel_reason"),
        "lateReason": item.get("late_reason"),
        "updatedAt": item.get("updated_at"),
        "locations": [_location(l) for l in locations],
    }


def _location(loc: dict[str, Any]) -> dict[str, Any]:
    return {
        "tiploc": loc.get("tpl"),
        "plannedArrival": loc.get("pta"),
        "plannedDeparture": loc.get("ptd"),
        "workingArrival": loc.get("wta"),
        "workingDeparture": loc.get("wtd"),
        "workingPass": loc.get("wtp"),
        "estimated": loc.get("et"),
        "actual": loc.get("at"),
        "platform": loc.get("plat"),
        "delayMinutes": loc.get("delay"),
        "cancelled": bool(loc.get("cancelled", False)),
    }


# --------------------------------------------------------------------------- #
# Departures
# --------------------------------------------------------------------------- #


def get_departures(code: str, query: dict[str, str]) -> dict[str, Any]:
    code = code.upper()
    if not re.fullmatch(r"[A-Z0-9]{3,7}", code):
        raise ValueError("code must be a CRS (3 letters) or TIPLOC")
    date = query.get("date") or time.strftime("%Y-%m-%d", time.gmtime())
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        raise ValueError("date must be YYYY-MM-DD")
    start = query.get("from") or "00:00"
    if not re.fullmatch(r"\d{2}:\d{2}", start):
        raise ValueError("from must be HH:MM")
    try:
        limit = min(int(query.get("limit", "30")), MAX_LIMIT)
    except ValueError:
        raise ValueError("limit must be a number") from None

    tiplocs = resolve_tiplocs(code)
    rows: list[dict[str, Any]] = []
    for tpl in tiplocs:
        resp = _db().query(
            TableName=TABLE_NAME,
            KeyConditionExpression="pk = :pk AND sk >= :from",
            ExpressionAttributeValues={
                ":pk": {"S": f"STN#{tpl}#{date}"},
                ":from": {"S": start},
            },
            Limit=limit,
        )
        rows.extend(_plain(i) for i in resp.get("Items", []))

    rows.sort(key=lambda r: r["sk"])
    departures = [
        {
            "rid": r.get("rid"),
            "uid": r.get("uid"),
            "toc": r.get("toc"),
            "tiploc": r.get("tpl"),
            "origin": r.get("origin"),
            "destination": r.get("destination"),
            "plannedDeparture": r.get("ptd"),
            "plannedArrival": r.get("pta"),
            "estimated": r.get("et"),
            "actual": r.get("at"),
            "platform": r.get("plat"),
            "delayMinutes": r.get("delay"),
            "cancelled": bool(r.get("cancelled") or r.get("service_cancelled")),
        }
        for r in rows[:limit]
    ]
    return _ok({"station": code, "tiplocs": tiplocs, "date": date, "departures": departures})


def resolve_tiplocs(code: str) -> list[str]:
    if len(code) == 3:
        resp = _db().get_item(
            TableName=TABLE_NAME,
            Key={"pk": {"S": "REF#CRS"}, "sk": {"S": code}},
        )
        item = resp.get("Item")
        if item:
            return sorted(_plain(item).get("tiplocs", [])) or [code]
    return [code]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _plain(item: dict[str, Any]) -> dict[str, Any]:
    return {k: _from_attr(v) for k, v in item.items()}


def _from_attr(v: dict[str, Any]) -> Any:
    ((kind, val),) = v.items()
    if kind == "S":
        return val
    if kind == "N":
        num = float(val)
        return int(num) if num.is_integer() else num
    if kind == "BOOL":
        return val
    if kind == "NULL":
        return None
    if kind == "M":
        return {k: _from_attr(x) for k, x in val.items()}
    if kind == "L":
        return [_from_attr(x) for x in val]
    if kind == "SS":
        return list(val)
    return val


def _ok(body: Any) -> dict[str, Any]:
    return {
        "statusCode": 200,
        "headers": {"content-type": "application/json", "cache-control": "max-age=15"},
        "body": json.dumps(body),
    }


def _error(status: int, code: str, message: str) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"content-type": "application/json"},
        "body": json.dumps({"error": code, "message": message}),
    }
