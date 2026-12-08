"""Daily timetable job (EventBridge Scheduler -> Lambda).

Darwin publishes two files each day:

* the timetable  ``YYYYMMDDhhmmss_v8.xml.gz``  - every planned journey
* reference data ``YYYYMMDDhhmmss_ref_v4.xml.gz`` - TIPLOC/CRS/station names,
  TOCs, late and cancellation reasons

The Rail Data Marketplace gives access to these through an S3 bucket. This
job finds the newest pair, copies the raw files into our archive and:

* writes journeys as gzipped JSON lines for Athena
* loads the CRS -> TIPLOC mapping into DynamoDB for the departures API

If the source isn't configured yet the job logs and exits, so the rest of the
stack can be deployed before the timetable subscription is sorted.
"""

from __future__ import annotations

import gzip
import io
import json
import logging
import os
import re
import xml.etree.ElementTree as ET
from collections import defaultdict
from collections.abc import Iterator
from typing import Any

import boto3

log = logging.getLogger()
log.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

SOURCE_PARAM = os.environ.get("TIMETABLE_SOURCE_PARAM", "")
ARCHIVE_BUCKET = os.environ.get("ARCHIVE_BUCKET", "")
TABLE_NAME = os.environ.get("TABLE_NAME", "")

TIMETABLE_RE = re.compile(r"(\d{14})_v\d+\.xml\.gz$")
REFERENCE_RE = re.compile(r"(\d{14})_ref_v\d+\.xml\.gz$")
JOURNEY_LOCATION_TAGS = {"OR", "OPOR", "IP", "OPIP", "PP", "DT", "OPDT"}


def _strip(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    source = _source_config()
    if not source:
        log.warning("timetable source not configured (%s), skipping", SOURCE_PARAM)
        return {"status": "skipped"}

    src_s3 = boto3.client(
        "s3",
        aws_access_key_id=source.get("access_key_id"),
        aws_secret_access_key=source.get("secret_access_key"),
        region_name=source.get("region", "eu-west-2"),
    )
    our_s3 = boto3.client("s3")

    keys = _list_keys(src_s3, source["bucket"], source.get("prefix", ""))
    timetable_key = latest(keys, TIMETABLE_RE)
    reference_key = latest(keys, REFERENCE_RE)
    result: dict[str, Any] = {"status": "ok"}

    if reference_key:
        data = _download(src_s3, source["bucket"], reference_key)
        day = _day_from_key(reference_key)
        _put(our_s3, f"raw/reference/dt={day}/{reference_key.rsplit('/', 1)[-1]}", data)
        crs_map = parse_reference(gzip.decompress(data))
        load_crs_map(boto3.client("dynamodb"), crs_map)
        result["crs_codes"] = len(crs_map)

    if timetable_key:
        data = _download(src_s3, source["bucket"], timetable_key)
        day = _day_from_key(timetable_key)
        _put(our_s3, f"raw/timetable/dt={day}/{timetable_key.rsplit('/', 1)[-1]}", data)
        out = io.BytesIO()
        count = 0
        with gzip.GzipFile(fileobj=out, mode="wb") as gz:
            for journey in iter_journeys(gzip.GzipFile(fileobj=io.BytesIO(data))):
                gz.write((json.dumps(journey, separators=(",", ":")) + "\n").encode())
                count += 1
        _put(our_s3, f"curated/timetable/dt={day}/journeys.jsonl.gz", out.getvalue())
        result["journeys"] = count

    log.info("timetable job finished: %s", result)
    return result


# --------------------------------------------------------------------------- #
# Source bucket
# --------------------------------------------------------------------------- #


def _source_config() -> dict[str, str] | None:
    if not SOURCE_PARAM:
        return None
    value = boto3.client("ssm").get_parameter(Name=SOURCE_PARAM, WithDecryption=True)["Parameter"][
        "Value"
    ]
    if value.strip() in ("", "none"):
        return None
    return json.loads(value)


def _list_keys(s3, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(o["Key"] for o in page.get("Contents", []))
    return keys


def latest(keys: list[str], pattern: re.Pattern[str]) -> str | None:
    matches = [(m.group(1), k) for k in keys if (m := pattern.search(k))]
    return max(matches)[1] if matches else None


def _day_from_key(key: str) -> str:
    stamp = re.search(r"(\d{14})", key).group(1)  # type: ignore[union-attr]
    return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"


def _download(s3, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def _put(s3, key: str, data: bytes) -> None:
    s3.put_object(Bucket=ARCHIVE_BUCKET, Key=key, Body=data)


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #


def iter_journeys(fileobj) -> Iterator[dict[str, Any]]:
    """Stream journeys out of a timetable file without loading it all."""
    for _, elem in ET.iterparse(fileobj, events=("end",)):
        if _strip(elem.tag) != "Journey":
            continue
        a = elem.attrib
        journey: dict[str, Any] = {
            "rid": a.get("rid"),
            "uid": a.get("uid"),
            "train_id": a.get("trainId"),
            "ssd": a.get("ssd"),
            "toc": a.get("toc"),
            "category": a.get("trainCat"),
            "passenger": a.get("isPassengerSvc", "true") == "true",
            "cancelled": a.get("can") == "true",
            "locations": [],
        }
        for child in elem:
            tag = _strip(child.tag)
            if tag not in JOURNEY_LOCATION_TAGS:
                continue
            c = child.attrib
            journey["locations"].append(
                {
                    "type": tag,
                    "tpl": c.get("tpl"),
                    "act": c.get("act"),
                    "plat": c.get("plat"),
                    "pta": c.get("pta"),
                    "ptd": c.get("ptd"),
                    "wta": c.get("wta"),
                    "wtd": c.get("wtd"),
                    "wtp": c.get("wtp"),
                    "cancelled": c.get("can") == "true",
                }
            )
        yield journey
        elem.clear()


def parse_reference(xml_bytes: bytes) -> dict[str, list[str]]:
    """CRS code -> list of TIPLOCs (big stations have several)."""
    crs_map: dict[str, set[str]] = defaultdict(set)
    for _, elem in ET.iterparse(io.BytesIO(xml_bytes), events=("end",)):
        if _strip(elem.tag) == "LocationRef":
            crs, tpl = elem.attrib.get("crs"), elem.attrib.get("tpl")
            if crs and tpl:
                crs_map[crs].add(tpl)
            elem.clear()
    return {crs: sorted(tpls) for crs, tpls in crs_map.items()}


def load_crs_map(dynamodb, crs_map: dict[str, list[str]]) -> None:
    items = [
        {
            "PutRequest": {
                "Item": {
                    "pk": {"S": "REF#CRS"},
                    "sk": {"S": crs},
                    "tiplocs": {"SS": tpls},
                }
            }
        }
        for crs, tpls in crs_map.items()
    ]
    for i in range(0, len(items), 25):
        batch = {TABLE_NAME: items[i : i + 25]}
        while batch:
            resp = dynamodb.batch_write_item(RequestItems=batch)
            batch = resp.get("UnprocessedItems") or {}
