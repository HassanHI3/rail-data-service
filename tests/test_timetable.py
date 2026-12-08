import gzip
import io
import re

from rail_data import timetable

TIMETABLE = b"""<?xml version="1.0"?>
<PportTimetable xmlns="http://www.thalesgroup.com/rtti/XmlTimetable/v8" timetableID="20261208020500">
  <Journey rid="202612087654321" uid="C12345" trainId="1C12" ssd="2026-12-08" toc="GR" trainCat="XX">
    <OR tpl="KNGX" act="TB" ptd="08:00" wtd="08:00" plat="4"/>
    <PP tpl="HRGYSWJ" wtp="08:13:30"/>
    <DT tpl="YORK" act="TF" pta="09:50" wta="09:50"/>
  </Journey>
  <Association tiploc="YORK" category="NP"/>
  <Journey rid="202612089999999" uid="C99999" trainId="5C99" ssd="2026-12-08" toc="GR" isPassengerSvc="false" can="true">
    <OPOR tpl="BNTNSDG" wtd="05:00"/>
    <OPDT tpl="KNGX" wta="05:20"/>
  </Journey>
</PportTimetable>
"""

REFERENCE = b"""<?xml version="1.0"?>
<PportTimetableRef xmlns="http://www.thalesgroup.com/rtti/XmlRefData/v4">
  <LocationRef tpl="KNGX" crs="KGX" toc="NR" locname="London Kings Cross"/>
  <LocationRef tpl="KGXMCAR" crs="KGX" locname="Kings Cross Mcar"/>
  <LocationRef tpl="HRGYSWJ" locname="Harringay South Jn"/>
</PportTimetableRef>
"""


def test_iter_journeys():
    journeys = list(timetable.iter_journeys(io.BytesIO(TIMETABLE)))
    assert [j["rid"] for j in journeys] == ["202612087654321", "202612089999999"]
    first, second = journeys
    assert [l["tpl"] for l in first["locations"]] == ["KNGX", "HRGYSWJ", "YORK"]
    assert first["locations"][0]["plat"] == "4"
    assert first["passenger"] is True
    assert second["passenger"] is False
    assert second["cancelled"] is True


def test_iter_journeys_from_gzip():
    data = gzip.compress(TIMETABLE)
    journeys = list(timetable.iter_journeys(gzip.GzipFile(fileobj=io.BytesIO(data))))
    assert len(journeys) == 2


def test_parse_reference():
    assert timetable.parse_reference(REFERENCE) == {"KGX": ["KGXMCAR", "KNGX"]}


def test_latest_picks_newest_file():
    keys = [
        "darwin/20261207020500_v8.xml.gz",
        "darwin/20261208020500_v8.xml.gz",
        "darwin/20261208020500_ref_v4.xml.gz",
    ]
    assert timetable.latest(keys, timetable.TIMETABLE_RE) == "darwin/20261208020500_v8.xml.gz"
    assert timetable.latest(keys, timetable.REFERENCE_RE).endswith("_ref_v4.xml.gz")
    assert timetable.latest([], re.compile("x")) is None


def test_skips_when_not_configured(monkeypatch):
    monkeypatch.setattr(timetable, "SOURCE_PARAM", "")
    assert timetable.handler({}) == {"status": "skipped"}
