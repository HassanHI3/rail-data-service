import hashlib
import json

import pytest

from rail_data import api, authorizer


class FakeDynamo:
    def __init__(self, items=None, rows=None):
        self.items = items or {}
        self.rows = rows or {}
        self.queries = []

    def get_item(self, TableName, Key):
        key = (Key["pk"]["S"], Key["sk"]["S"])
        return {"Item": self.items[key]} if key in self.items else {}

    def query(self, **kwargs):
        self.queries.append(kwargs)
        pk = kwargs["ExpressionAttributeValues"][":pk"]["S"]
        start = kwargs["ExpressionAttributeValues"][":from"]["S"]
        return {"Items": [r for r in self.rows.get(pk, []) if r["sk"]["S"] >= start]}


def _event(route, **params):
    query = params.pop("query", None)
    return {"routeKey": route, "pathParameters": params, "queryStringParameters": query}


def _loc(tpl, wtd, ptd=None, **extra):
    m = {"tpl": {"S": tpl}, "wtd": {"S": wtd}}
    if ptd:
        m["ptd"] = {"S": ptd}
    for k, v in extra.items():
        m[k] = {"N": str(v)} if isinstance(v, int) else {"S": v}
    return {"M": m}


@pytest.fixture
def db(monkeypatch):
    fake = FakeDynamo(
        items={
            ("SVC#202612087654321", "LATEST"): {
                "pk": {"S": "SVC#202612087654321"},
                "uid": {"S": "C12345"},
                "origin": {"S": "KNGX"},
                "cancelled": {"BOOL": False},
                "L_FNPK@08:10": _loc("FNPK", "08:10", "08:10", delay=16),
                "L_KNGX@08:00": _loc("KNGX", "08:00", "08:00", at="08:02", delay=2),
            },
            ("REF#CRS", "KGX"): {"tiplocs": {"SS": ["KNGX"]}},
        },
        rows={
            "STN#KNGX#2026-12-08": [
                {"sk": {"S": "07:30#1"}, "rid": {"S": "1"}, "ptd": {"S": "07:30"}},
                {"sk": {"S": "08:00#2"}, "rid": {"S": "2"}, "ptd": {"S": "08:00"}},
            ]
        },
    )
    monkeypatch.setattr(api, "_db", lambda: fake)
    return fake


def test_health():
    resp = api.handler(_event("GET /v1/health"))
    assert resp["statusCode"] == 200


def test_get_service_orders_locations(db):
    resp = api.handler(_event("GET /v1/services/{rid}", rid="202612087654321"))
    body = json.loads(resp["body"])
    assert resp["statusCode"] == 200
    assert [l["tiploc"] for l in body["locations"]] == ["KNGX", "FNPK"]
    assert body["locations"][0]["actual"] == "08:02"
    assert body["locations"][1]["delayMinutes"] == 16


def test_service_not_found(db):
    resp = api.handler(_event("GET /v1/services/{rid}", rid="202612080000000"))
    assert resp["statusCode"] == 404


def test_bad_rid(db):
    resp = api.handler(_event("GET /v1/services/{rid}", rid="abc"))
    assert resp["statusCode"] == 400


def test_departures_by_crs(db):
    resp = api.handler(
        _event(
            "GET /v1/stations/{code}/departures",
            code="kgx",
            query={"date": "2026-12-08", "from": "07:45"},
        )
    )
    body = json.loads(resp["body"])
    assert body["tiplocs"] == ["KNGX"]
    assert [d["rid"] for d in body["departures"]] == ["2"]


def test_departures_validation(db):
    resp = api.handler(
        _event("GET /v1/stations/{code}/departures", code="KGX", query={"date": "8/12/26"})
    )
    assert resp["statusCode"] == 400


def test_authorizer_accepts_known_key():
    key = "s3cret"
    keys = authorizer.parse_keys(f"soros:{hashlib.sha256(key.encode()).hexdigest()},none")
    assert authorizer.check(key, keys) == "soros"
    assert authorizer.check("wrong", keys) is None
    assert authorizer.check(None, keys) is None
