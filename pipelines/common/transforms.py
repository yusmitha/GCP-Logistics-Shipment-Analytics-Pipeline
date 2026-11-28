"""Pure-Python cleansing, validation and enrichment logic.

Everything here is plain functions on dicts so it can be unit-tested without
Beam, reused by the batch and streaming pipelines, and reasoned about easily.
"""

from __future__ import annotations

import csv
import json
import re
from datetime import date, datetime, timezone

from pipelines.common.schema import (
    MAX_DISTANCE_MILES,
    MAX_WEIGHT_KG,
    REQUIRED_SHIPMENT_FIELDS,
    SHIPMENT_FIELDS,
    VALID_CARRIERS,
    VALID_DELAY_REASONS,
    VALID_EVENT_TYPES,
    VALID_REGIONS,
    VALID_SERVICE_TYPES,
    VALID_STATUSES,
)

DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d")

_STATUS_LOOKUP = {s.lower().replace(" ", "_"): s for s in VALID_STATUSES}
_SERVICE_LOOKUP = {s.lower(): s for s in VALID_SERVICE_TYPES}
_REGION_LOOKUP = {s.lower(): s for s in VALID_REGIONS}
_CARRIER_LOOKUP = {s.lower().replace(" ", ""): s for s in VALID_CARRIERS}
_NUMBER_RE = re.compile(r"[-+]?\d*\.?\d+")


class ParseError(ValueError):
    """Raised when a raw line cannot be split into the expected columns."""


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #
def parse_csv_line(line: str) -> dict:
    """Split one CSV line into a dict keyed by SHIPMENT_FIELDS."""
    values = next(csv.reader([line]))
    if len(values) != len(SHIPMENT_FIELDS):
        raise ParseError(f"expected {len(SHIPMENT_FIELDS)} columns, got {len(values)}")
    return dict(zip(SHIPMENT_FIELDS, values, strict=True))


def parse_date(value: str | None) -> date | None:
    """Parse a date in any accepted format. Raises ValueError if it is not a real date."""
    if value is None:
        return None
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"unparseable date '{value}'")


def _to_number(value: str | None) -> float | None:
    """Pull the number out of values like '4.5kg', '$24.99' or ' 925 '."""
    if value is None:
        return None
    match = _NUMBER_RE.search(value.replace(",", ""))
    if not match:
        raise ValueError(f"not a number: '{value}'")
    return float(match.group())


# --------------------------------------------------------------------------- #
# Normalisation (fix what can be fixed safely)
# --------------------------------------------------------------------------- #
def normalize_shipment(raw: dict) -> tuple[dict, list[str]]:
    """Standardise types, casing and formats.

    Returns the cleaned record and a list of errors for values that could not
    be coerced. Values that cannot be coerced are set to None.
    """
    errors: list[str] = []
    rec: dict = {}

    for key in SHIPMENT_FIELDS:
        val = raw.get(key)
        if isinstance(val, str):
            val = val.strip()
            if val == "" or val.lower() in {"null", "none", "nan", "n/a"}:
                val = None
        rec[key] = val

    for key in ("shipment_id", "customer_id", "warehouse_id"):
        if rec[key]:
            rec[key] = rec[key].upper()

    for key in ("origin_city", "destination_city"):
        if rec[key]:
            rec[key] = " ".join(w.capitalize() for w in rec[key].split())

    if rec["shipment_status"]:
        key = re.sub(r"[\s\-]+", "_", rec["shipment_status"].lower())
        rec["shipment_status"] = _STATUS_LOOKUP.get(key, rec["shipment_status"])
    if rec["service_type"]:
        rec["service_type"] = _SERVICE_LOOKUP.get(rec["service_type"].lower(), rec["service_type"])
    if rec["region"]:
        rec["region"] = _REGION_LOOKUP.get(rec["region"].lower(), rec["region"])
    if rec["carrier"]:
        rec["carrier"] = _CARRIER_LOOKUP.get(rec["carrier"].lower().replace(" ", ""), rec["carrier"])
    if rec["delay_reason"]:
        rec["delay_reason"] = rec["delay_reason"].title()

    for key in ("shipment_date", "expected_delivery_date", "actual_delivery_date"):
        try:
            parsed = parse_date(rec[key])
            rec[key] = parsed.isoformat() if parsed else None
        except ValueError as exc:
            errors.append(f"{key}: {exc}")
            rec[key] = None

    for key, caster in (("package_weight_kg", float), ("shipping_cost", float), ("distance_miles", int)):
        try:
            num = _to_number(rec[key])
            rec[key] = None if num is None else (round(num, 2) if caster is float else int(round(num)))
        except ValueError as exc:
            errors.append(f"{key}: {exc}")
            rec[key] = None

    return rec, errors


# --------------------------------------------------------------------------- #
# Validation (business rules — reject, never silently fix)
# --------------------------------------------------------------------------- #
def validate_shipment(rec: dict) -> list[str]:
    errors: list[str] = []

    for key in REQUIRED_SHIPMENT_FIELDS:
        if rec.get(key) is None:
            errors.append(f"{key}: missing required value")

    if rec.get("shipment_id") and not re.fullmatch(r"SHP\d{6,}", rec["shipment_id"]):
        errors.append("shipment_id: bad format")
    if rec.get("shipment_status") and rec["shipment_status"] not in VALID_STATUSES:
        errors.append(f"shipment_status: invalid value '{rec['shipment_status']}'")
    if rec.get("service_type") and rec["service_type"] not in VALID_SERVICE_TYPES:
        errors.append(f"service_type: invalid value '{rec['service_type']}'")
    if rec.get("carrier") and rec["carrier"] not in VALID_CARRIERS:
        errors.append(f"carrier: invalid value '{rec['carrier']}'")
    if rec.get("region") and rec["region"] not in VALID_REGIONS:
        errors.append(f"region: invalid value '{rec['region']}'")
    if rec.get("delay_reason") and rec["delay_reason"] not in VALID_DELAY_REASONS:
        errors.append(f"delay_reason: invalid value '{rec['delay_reason']}'")

    w = rec.get("package_weight_kg")
    if w is not None and not (0 < w <= MAX_WEIGHT_KG):
        errors.append(f"package_weight_kg: out of range ({w})")
    c = rec.get("shipping_cost")
    if c is not None and c < 0:
        errors.append(f"shipping_cost: negative ({c})")
    d = rec.get("distance_miles")
    if d is not None and not (0 < d <= MAX_DISTANCE_MILES):
        errors.append(f"distance_miles: out of range ({d})")

    if rec.get("origin_city") and rec.get("origin_city") == rec.get("destination_city"):
        errors.append("route: origin equals destination")

    ship, exp, act = rec.get("shipment_date"), rec.get("expected_delivery_date"), rec.get("actual_delivery_date")
    if ship and exp and exp < ship:
        errors.append("expected_delivery_date: before shipment_date")
    if ship and act and act < ship:
        errors.append("actual_delivery_date: before shipment_date")
    if rec.get("shipment_status") == "Delivered" and not act:
        errors.append("actual_delivery_date: required when status is Delivered")
    if rec.get("shipment_status") in {"In Transit", "Out for Delivery", "Cancelled"} and act:
        errors.append("actual_delivery_date: must be empty for an undelivered shipment")

    return errors


# --------------------------------------------------------------------------- #
# Enrichment
# --------------------------------------------------------------------------- #
def enrich_shipment(rec: dict, now: datetime | None = None) -> dict:
    """Add derived analytical columns. Expects a record that passed validation."""
    out = dict(rec)
    ship = date.fromisoformat(rec["shipment_date"])
    exp = date.fromisoformat(rec["expected_delivery_date"])
    act = date.fromisoformat(rec["actual_delivery_date"]) if rec.get("actual_delivery_date") else None

    out["route"] = f"{rec['origin_city']} -> {rec['destination_city']}"
    out["transit_days"] = (act - ship).days if act else None
    out["delay_days"] = max(0, (act - exp).days) if act else None
    out["is_delayed"] = bool((act and act > exp) or rec["shipment_status"] == "Exception")
    out["is_on_time"] = (act <= exp) if act else None
    out["ingestion_timestamp"] = (now or datetime.now(timezone.utc)).isoformat()
    return out


def completeness_score(rec: dict) -> tuple[int, str]:
    """Rank duplicate candidates: most populated record wins, then latest delivery date."""
    filled = sum(1 for k in SHIPMENT_FIELDS if rec.get(k) is not None)
    return filled, rec.get("actual_delivery_date") or ""


def pick_best_duplicate(records) -> dict:
    """Combine function for de-duplication by shipment_id (associative, so Beam can lift it)."""
    return max(records, key=completeness_score)


def build_rejected(pipeline: str, raw: str | dict, errors: list[str], now: datetime | None = None) -> dict:
    return {
        "pipeline": pipeline,
        "raw_record": raw if isinstance(raw, str) else json.dumps(raw, default=str),
        "errors": errors,
        "rejected_at": (now or datetime.now(timezone.utc)).isoformat(),
    }


# --------------------------------------------------------------------------- #
# Streaming events
# --------------------------------------------------------------------------- #
def parse_event(payload: bytes | str) -> dict:
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")
    data = json.loads(payload)
    if not isinstance(data, dict):
        raise ValueError("event payload must be a JSON object")
    return data


def validate_event(evt: dict) -> list[str]:
    errors = []
    for key in ("event_id", "shipment_id", "event_type", "event_timestamp"):
        if not evt.get(key):
            errors.append(f"{key}: missing required value")
    if evt.get("event_type") and evt["event_type"] not in VALID_EVENT_TYPES:
        errors.append(f"event_type: invalid value '{evt['event_type']}'")
    if evt.get("event_timestamp"):
        try:
            datetime.fromisoformat(str(evt["event_timestamp"]).replace("Z", "+00:00"))
        except ValueError:
            errors.append("event_timestamp: not ISO-8601")
    for key, lo, hi in (("latitude", -90, 90), ("longitude", -180, 180)):
        v = evt.get(key)
        if v is not None:
            try:
                if not lo <= float(v) <= hi:
                    errors.append(f"{key}: out of range")
            except (TypeError, ValueError):
                errors.append(f"{key}: not numeric")
    return errors


def clean_event(evt: dict, now: datetime | None = None) -> dict:
    """Project an event onto the BigQuery schema columns."""
    ts = datetime.fromisoformat(str(evt["event_timestamp"]).replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return {
        "event_id": evt["event_id"],
        "shipment_id": str(evt["shipment_id"]).upper(),
        "event_type": evt["event_type"],
        "event_timestamp": ts.astimezone(timezone.utc).isoformat(),
        "facility_city": evt.get("facility_city"),
        "carrier": evt.get("carrier"),
        "latitude": float(evt["latitude"]) if evt.get("latitude") is not None else None,
        "longitude": float(evt["longitude"]) if evt.get("longitude") is not None else None,
        "exception_code": evt.get("exception_code"),
        "processing_timestamp": (now or datetime.now(timezone.utc)).isoformat(),
    }
