import json
from pathlib import Path

import pytest

from rail_data.darwin import decode_envelope, delay_minutes, extract_updates, message_types

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def ts_xml():
    return (FIXTURES / "ts_message.xml").read_bytes()


@pytest.fixture
def schedule_json():
    return (FIXTURES / "schedule_message.json").read_text()


def test_decode_raw_xml(ts_xml):
    pport = decode_envelope(ts_xml)
    assert pport["ts"].startswith("2026-12-08")
    assert "uR" in pport


def test_decode_xml_inside_json_envelope(ts_xml):
    envelope = json.dumps({"bytes": ts_xml.decode()})
    pport = decode_envelope(envelope)
    assert extract_updates(pport)[0].rid == "202612087654321"


def test_decode_json_envelope(schedule_json):
    pport = decode_envelope(schedule_json)
    assert pport["version"] == "16.1"


def test_train_status(ts_xml):
    (upd,) = extract_updates(decode_envelope(ts_xml))
    assert upd.kind == "TS"
    assert upd.uid == "C12345"
    assert upd.late_reason == "104"

    kgx, fpk, pass_point = upd.locations
    assert kgx.tpl == "KNGX"
    assert kgx.at == "08:02"
    assert kgx.plat == "4"
    assert kgx.delay == 2

    # departure forecast wins over arrival
    assert fpk.et == "08:26"
    assert fpk.delay == 16
    assert fpk.is_public

    assert pass_point.et == "08:29"
    assert not pass_point.is_public
    assert pass_point.key == "HRGYSWJ@08:13:30"


def test_schedule_cancellation_and_midnight_order(schedule_json):
    (upd,) = extract_updates(decode_envelope(schedule_json))
    assert upd.kind == "schedule"
    assert upd.cancelled is True
    assert upd.toc == "GR"
    assert upd.origin == "KNGX"
    assert upd.destination == "YORK"
    # 23:55 -> 00:10 -> 00:40 -> 01:50 even though the clock wraps
    assert [l.tpl for l in upd.locations] == ["KNGX", "HTFDS", "PBRO", "YORK"]


def test_message_types(ts_xml, schedule_json):
    assert message_types(decode_envelope(ts_xml)) == ["TS"]
    assert message_types(decode_envelope(schedule_json)) == ["schedule"]


@pytest.mark.parametrize(
    "planned, actual, expected",
    [
        ("08:00", "08:05", 5),
        ("08:00", "07:58", -2),
        ("23:58", "00:03", 5),
        ("00:02", "23:59", -3),
        ("08:00:30", "08:01", 1),
        (None, "08:00", None),
    ],
)
def test_delay_minutes(planned, actual, expected):
    assert delay_minutes(planned, actual) == expected


def test_ignores_messages_without_rid():
    assert extract_updates({"uR": {"TS": {"uid": "X"}}}) == []
