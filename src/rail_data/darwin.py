"""Parsing for Darwin Push Port messages.

The Rail Data Marketplace Kafka topic wraps each Push Port message in a JSON
envelope. The interesting part sits in the ``bytes`` field, which holds either
a JSON-encoded Push Port document (JSON topic) or raw XML (XML topic). Both
shapes are normalised into the same nested dict so the rest of the code does
not care which topic we subscribe to.

Attribute and element names are matched case-insensitively and without XML
namespaces, because the JSON flavour of the feed does not keep them.
"""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Any

TEXT_KEY = "_text"

# Location element names used in Darwin schedule messages.
SCHEDULE_LOCATION_TAGS = ("OR", "OPOR", "IP", "OPIP", "PP", "DT", "OPDT")


# --------------------------------------------------------------------------- #
# Envelope decoding
# --------------------------------------------------------------------------- #


def decode_envelope(raw: bytes | str) -> dict[str, Any]:
    """Turn a raw Kafka value into a Push Port dict (the ``Pport`` element)."""
    text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
    text = text.strip()

    if text.startswith("<"):
        return _unwrap_pport(xml_to_dict(ET.fromstring(text)))

    outer = json.loads(text)
    inner = _get(outer, "bytes") if isinstance(outer, dict) else None
    if inner is None:
        return _unwrap_pport(outer)

    if isinstance(inner, str):
        inner = inner.strip()
        if inner.startswith("<"):
            return _unwrap_pport(xml_to_dict(ET.fromstring(inner)))
        inner = json.loads(inner)
    return _unwrap_pport(inner)


def _unwrap_pport(doc: Any) -> dict[str, Any]:
    if isinstance(doc, dict):
        pport = _get(doc, "Pport")
        if isinstance(pport, dict):
            return pport
        return doc
    raise ValueError("Push Port message is not an object")


def xml_to_dict(elem: ET.Element) -> dict[str, Any]:
    """Convert an element into a dict: attributes become keys, child elements
    become keys (a list when repeated), text goes under ``_text``."""
    node: dict[str, Any] = {_strip_ns(k): v for k, v in elem.attrib.items()}
    for child in elem:
        tag = _strip_ns(child.tag)
        value = xml_to_dict(child)
        if tag in node:
            if not isinstance(node[tag], list):
                node[tag] = [node[tag]]
            node[tag].append(value)
        else:
            node[tag] = value
    text = (elem.text or "").strip()
    if text:
        node[TEXT_KEY] = text
    return node


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #


def _get(d: Any, key: str, default: Any = None) -> Any:
    """Case-insensitive dict lookup."""
    if not isinstance(d, dict):
        return default
    if key in d:
        return d[key]
    lower = key.lower()
    for k, v in d.items():
        if isinstance(k, str) and k.lower() == lower:
            return v
    return default


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _text(value: Any) -> str | None:
    """Plain value of an attribute or a text-only element."""
    if value is None:
        return None
    if isinstance(value, dict):
        value = _get(value, TEXT_KEY) or _get(value, "value")
    if value is None:
        return None
    value = str(value).strip()
    return value or None


def _truthy(value: Any) -> bool:
    return str(_text(value) or "").lower() in ("true", "1", "yes")


def to_minutes(hhmm: str | None) -> int | None:
    """'14:05' or '14:05:30' -> minutes past midnight."""
    if not hhmm:
        return None
    try:
        parts = hhmm.split(":")
        return int(parts[0]) * 60 + int(parts[1])
    except (ValueError, IndexError):
        return None


def delay_minutes(planned: str | None, actual: str | None) -> int | None:
    """Difference actual - planned in minutes, coping with midnight."""
    p, a = to_minutes(planned), to_minutes(actual)
    if p is None or a is None:
        return None
    diff = a - p
    if diff < -720:
        diff += 1440
    elif diff > 720:
        diff -= 1440
    return diff


# --------------------------------------------------------------------------- #
# Extracted records
# --------------------------------------------------------------------------- #


@dataclass
class LocationUpdate:
    tpl: str
    wta: str | None = None
    wtd: str | None = None
    wtp: str | None = None
    pta: str | None = None
    ptd: str | None = None
    et: str | None = None
    at: str | None = None
    plat: str | None = None
    cancelled: bool = False

    @property
    def key(self) -> str:
        """Unique within a service: the same TIPLOC can appear twice on
        circular routes, so add the working time."""
        return f"{self.tpl}@{self.wta or self.wtd or self.wtp or ''}"

    @property
    def planned(self) -> str | None:
        return self.ptd or self.pta or self.wtd or self.wta or self.wtp

    @property
    def delay(self) -> int | None:
        return delay_minutes(self.planned, self.at or self.et)

    @property
    def is_public(self) -> bool:
        return bool(self.ptd or self.pta)

    def to_item(self) -> dict[str, Any]:
        item = {
            "tpl": self.tpl,
            "wta": self.wta,
            "wtd": self.wtd,
            "wtp": self.wtp,
            "pta": self.pta,
            "ptd": self.ptd,
            "et": self.et,
            "at": self.at,
            "plat": self.plat,
            "cancelled": self.cancelled,
            "delay": self.delay,
        }
        return {k: v for k, v in item.items() if v is not None}


@dataclass
class ServiceUpdate:
    """Everything one message told us about one train (RID)."""

    rid: str
    kind: str  # "TS" (train status) or "schedule"
    uid: str | None = None
    ssd: str | None = None
    toc: str | None = None
    train_id: str | None = None
    cancelled: bool | None = None
    cancel_reason: str | None = None
    late_reason: str | None = None
    origin: str | None = None
    destination: str | None = None
    locations: list[LocationUpdate] = field(default_factory=list)


def extract_updates(pport: dict[str, Any]) -> list[ServiceUpdate]:
    """Pull train status and schedule updates out of a Push Port message.

    Other message types (station messages, alarms, formations, ...) are kept
    in the history archive but ignored here.
    """
    updates: list[ServiceUpdate] = []
    for container_key in ("uR", "sR"):
        container = _get(pport, container_key)
        for container_item in _as_list(container):
            for ts in _as_list(_get(container_item, "TS")):
                upd = _parse_train_status(ts)
                if upd:
                    updates.append(upd)
            for sch in _as_list(_get(container_item, "schedule")):
                upd = _parse_schedule(sch)
                if upd:
                    updates.append(upd)
    return updates


def message_types(pport: dict[str, Any]) -> list[str]:
    """Names of the update elements in a message, e.g. ['TS', 'schedule']."""
    types: set[str] = set()
    for container_key in ("uR", "sR"):
        for container_item in _as_list(_get(pport, container_key)):
            if isinstance(container_item, dict):
                types.update(k for k, v in container_item.items() if isinstance(v, (dict, list)))
    return sorted(types)


def _parse_train_status(ts: dict[str, Any]) -> ServiceUpdate | None:
    rid = _text(_get(ts, "rid"))
    if not rid:
        return None
    upd = ServiceUpdate(
        rid=rid,
        kind="TS",
        uid=_text(_get(ts, "uid")),
        ssd=_text(_get(ts, "ssd")),
        late_reason=_text(_get(ts, "LateReason")),
    )
    for loc in _as_list(_get(ts, "Location")):
        tpl = _text(_get(loc, "tpl"))
        if not tpl:
            continue
        lu = LocationUpdate(
            tpl=tpl,
            wta=_text(_get(loc, "wta")),
            wtd=_text(_get(loc, "wtd")),
            wtp=_text(_get(loc, "wtp")),
            pta=_text(_get(loc, "pta")),
            ptd=_text(_get(loc, "ptd")),
            plat=_text(_get(loc, "plat")),
        )
        # Departure info is the most useful, then pass, then arrival.
        for kind in ("dep", "pass", "arr"):
            forecast = _get(loc, kind)
            if isinstance(forecast, dict):
                lu.at = lu.at or _text(_get(forecast, "at"))
                lu.et = lu.et or _text(_get(forecast, "et")) or _text(_get(forecast, "wet"))
        upd.locations.append(lu)
    return upd


def _parse_schedule(sch: dict[str, Any]) -> ServiceUpdate | None:
    rid = _text(_get(sch, "rid"))
    if not rid:
        return None
    upd = ServiceUpdate(
        rid=rid,
        kind="schedule",
        uid=_text(_get(sch, "uid")),
        ssd=_text(_get(sch, "ssd")),
        toc=_text(_get(sch, "toc")),
        train_id=_text(_get(sch, "trainId")),
        cancel_reason=_text(_get(sch, "cancelReason")),
    )
    all_cancelled = True
    any_location = False
    for tag in SCHEDULE_LOCATION_TAGS:
        for loc in _as_list(_get(sch, tag)):
            tpl = _text(_get(loc, "tpl"))
            if not tpl:
                continue
            any_location = True
            cancelled = _truthy(_get(loc, "can"))
            all_cancelled = all_cancelled and cancelled
            lu = LocationUpdate(
                tpl=tpl,
                wta=_text(_get(loc, "wta")),
                wtd=_text(_get(loc, "wtd")),
                wtp=_text(_get(loc, "wtp")),
                pta=_text(_get(loc, "pta")),
                ptd=_text(_get(loc, "ptd")),
                plat=_text(_get(loc, "plat")),
                cancelled=cancelled,
            )
            upd.locations.append(lu)
            if tag in ("OR", "OPOR") and upd.origin is None:
                upd.origin = tpl
            if tag in ("DT", "OPDT"):
                upd.destination = tpl
    if any_location:
        upd.cancelled = all_cancelled or _truthy(_get(sch, "deleted"))
    # Grouping by tag loses the document order, so put the calling points back
    # in time order. Times earlier than the origin belong to the next day.
    start = next(
        (to_minutes(l.wtd or l.wta or l.wtp) for l in upd.locations if l.tpl == upd.origin),
        None,
    )

    def _order(loc: LocationUpdate) -> int:
        mins = to_minutes(loc.wta or loc.wtd or loc.wtp) or 0
        if start is not None and mins < start - 60:
            mins += 1440
        return mins

    upd.locations.sort(key=_order)
    return upd
