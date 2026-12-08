import json
from pathlib import Path

import pytest

from rail_data import processor
from rail_data.batching import MAX_SQS_BODY, pack_batch, unpack_batch

FIXTURES = Path(__file__).parent / "fixtures"


class FakeDynamo:
    def __init__(self):
        self.updates = []

    def update_item(self, **kwargs):
        self.updates.append(kwargs)


class FakeFirehose:
    def __init__(self):
        self.records = []

    def put_record_batch(self, DeliveryStreamName, Records):
        self.records.extend(Records)
        return {"FailedPutCount": 0, "RequestResponses": [{} for _ in Records]}


class FakeEvents:
    def __init__(self):
        self.entries = []

    def put_events(self, Entries):
        self.entries.extend(Entries)
        return {"FailedEntryCount": 0}


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setattr(processor, "TABLE_NAME", "rail")
    monkeypatch.setattr(processor, "FIREHOSE_STREAM", "history")
    monkeypatch.setattr(processor, "EVENT_BUS", "rail-events")
    monkeypatch.setattr(processor, "STATION_INDEX", True)
    monkeypatch.setattr(processor, "DELAY_EVENT_MINUTES", 15)


def _body(*values):
    msgs = [{"p": 0, "o": i, "ts": 1765181702000, "v": v} for i, v in enumerate(values)]
    (body,) = pack_batch(msgs)
    return body


def test_batch_roundtrip():
    msgs = [{"p": 1, "o": i, "ts": 0, "v": "x" * 100} for i in range(50)]
    bodies = pack_batch(msgs)
    assert len(bodies) == 1
    assert unpack_batch(bodies[0]) == msgs


def test_batch_splits_when_too_big():
    import os

    # random data doesn't compress, so this has to be split
    msgs = [{"p": 0, "o": i, "ts": 0, "v": os.urandom(30_000).hex()} for i in range(20)]
    bodies = pack_batch(msgs)
    assert len(bodies) > 1
    assert all(len(b) <= MAX_SQS_BODY for b in bodies)
    assert sum(len(unpack_batch(b)) for b in bodies) == 20


def test_process_batch_writes_everything(configured):
    ts = (FIXTURES / "ts_message.xml").read_text()
    sched = (FIXTURES / "schedule_message.json").read_text()
    db, fh, ev = FakeDynamo(), FakeFirehose(), FakeEvents()

    processor.process_batch(_body(ts, sched, "not darwin at all"), db, fh, ev)

    # every message is archived, even the broken one, packed into one record
    assert len(fh.records) == 1
    lines = [json.loads(l) for l in fh.records[0]["Data"].splitlines()]
    assert len(lines) == 3
    assert [l["parsed"] for l in lines] == [True, True, False]
    assert lines[0]["rids"] == ["202612087654321"]
    assert lines[2]["payload"] == "not darwin at all"

    keys = {(u["Key"]["pk"]["S"], u["Key"]["sk"]["S"]) for u in db.updates}
    assert ("SVC#202612087654321", "LATEST") in keys
    assert ("SVC#202612081111111", "LATEST") in keys
    # public stops get a station board row, passing points don't
    assert ("STN#KNGX#2026-12-08", "08:00#202612087654321") in keys
    assert not any(k[0].startswith("STN#HRGYSWJ") for k in keys)

    types = sorted(e["DetailType"] for e in ev.entries)
    assert types == ["ServiceCancelled"]  # KNGX is only 2 min late and FPK is a forecast


def test_delay_event_on_actual_time(configured, monkeypatch):
    monkeypatch.setattr(processor, "DELAY_EVENT_MINUTES", 2)
    ts = (FIXTURES / "ts_message.xml").read_text()
    ev = FakeEvents()
    processor.process_batch(_body(ts), FakeDynamo(), FakeFirehose(), ev)
    (event,) = ev.entries
    detail = json.loads(event["Detail"])
    assert event["DetailType"] == "ServiceDelayed"
    assert detail["tpl"] == "KNGX"
    assert detail["delay_minutes"] == 2


def test_merge_keeps_fields_from_earlier_updates():
    from rail_data.darwin import LocationUpdate, ServiceUpdate

    a = ServiceUpdate(rid="1", kind="schedule", toc="GR")
    a.locations = [LocationUpdate(tpl="KNGX", wtd="08:00", ptd="08:00", plat="4")]
    b = ServiceUpdate(rid="1", kind="TS")
    b.locations = [LocationUpdate(tpl="KNGX", wtd="08:00", et="08:07")]

    merged = processor.merge_updates([a, b])["1"]
    (loc,) = merged.locations
    assert merged.toc == "GR"
    assert loc.ptd == "08:00"
    assert loc.plat == "4"
    assert loc.et == "08:07"
    assert loc.delay == 7


def test_large_service_is_split_into_several_updates(configured):
    from rail_data.darwin import LocationUpdate, ServiceUpdate

    upd = ServiceUpdate(rid="9", kind="TS", ssd="2026-12-08")
    upd.locations = [LocationUpdate(tpl=f"T{i}", wtp=f"10:{i:02d}") for i in range(45)]
    db = FakeDynamo()
    processor.write_latest(db, {"9": upd})
    svc = [u for u in db.updates if u["Key"]["pk"]["S"] == "SVC#9"]
    assert len(svc) == 3  # 20 + 20 + 5


def test_handler_reports_failed_messages(configured, monkeypatch):
    monkeypatch.setattr(processor, "_clients", lambda: (FakeDynamo(), FakeFirehose(), FakeEvents()))
    event = {
        "Records": [
            {"messageId": "good", "body": _body("<Pport/>")},
            {"messageId": "bad", "body": "{not json"},
        ]
    }
    assert processor.handler(event) == {"batchItemFailures": [{"itemIdentifier": "bad"}]}


def test_handler_fails_everything_after_a_bad_message(configured, monkeypatch):
    monkeypatch.setattr(processor, "_clients", lambda: (FakeDynamo(), FakeFirehose(), FakeEvents()))
    event = {
        "Records": [
            {"messageId": "bad", "body": "{not json"},
            {"messageId": "later", "body": _body("<Pport/>")},
        ]
    }
    failed = [f["itemIdentifier"] for f in processor.handler(event)["batchItemFailures"]]
    assert failed == ["bad", "later"]
