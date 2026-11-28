from datetime import datetime, timezone

import pytest

from pipelines.common.schema import SHIPMENT_FIELDS, load_bq_fields
from pipelines.common.transforms import (
    ParseError,
    clean_event,
    enrich_shipment,
    normalize_shipment,
    parse_csv_line,
    pick_best_duplicate,
    validate_event,
    validate_shipment,
)


def test_parse_csv_line_handles_quoted_commas():
    line = 'SHP000001,CUST1,"Dallas, TX",Chicago,2026-01-10,2026-01-13,,In Transit,Ground,1,2,3,Carrier A,,Southwest,WH1'
    rec = parse_csv_line(line)
    assert rec["origin_city"] == "Dallas, TX"
    assert list(rec) == SHIPMENT_FIELDS


def test_parse_csv_line_rejects_wrong_column_count():
    with pytest.raises(ParseError):
        parse_csv_line("a,b,c")


def test_clean_record_passes(clean_raw):
    rec, errors = normalize_shipment(clean_raw)
    assert errors == []
    assert validate_shipment(rec) == []
    assert rec["package_weight_kg"] == 4.5 and rec["distance_miles"] == 925


@pytest.mark.parametrize(
    "field,dirty,expected",
    [
        ("shipment_status", "in_transit", "In Transit"),
        ("shipment_status", "OUT_FOR_DELIVERY", "Out for Delivery"),
        ("package_weight_kg", "4.5kg", 4.5),
        ("shipping_cost", "$24.99", 24.99),
        ("shipment_date", "01/10/2026", "2026-01-10"),
        ("origin_city", "  salt lake city ", "Salt Lake City"),
        ("carrier", "carrier a", "Carrier A"),
    ],
)
def test_fixable_inconsistencies_are_normalized(clean_raw, field, dirty, expected):
    clean_raw[field] = dirty
    if field == "shipment_status":
        clean_raw["actual_delivery_date"] = ""
    rec, errors = normalize_shipment(clean_raw)
    assert errors == []
    assert rec[field] == expected


@pytest.mark.parametrize(
    "field,bad,error_prefix",
    [
        ("customer_id", "", "customer_id"),
        ("expected_delivery_date", "2026-02-30", "expected_delivery_date"),
        ("expected_delivery_date", "2026-01-01", "expected_delivery_date"),  # before shipment date
        ("package_weight_kg", "-4.5", "package_weight_kg"),
        ("shipment_status", "Lost??", "shipment_status"),
        ("destination_city", "Dallas", "route"),
        ("actual_delivery_date", "", "actual_delivery_date"),  # Delivered without a date
    ],
)
def test_fatal_defects_are_rejected(clean_raw, field, bad, error_prefix):
    clean_raw[field] = bad
    rec, errors = normalize_shipment(clean_raw)
    errors += validate_shipment(rec)
    assert any(e.startswith(error_prefix) for e in errors), errors


def test_enrich_derives_delay_columns(clean_raw):
    rec, _ = normalize_shipment(clean_raw)
    out = enrich_shipment(rec, now=datetime(2026, 1, 15, tzinfo=timezone.utc))
    assert out["transit_days"] == 4
    assert out["delay_days"] == 1
    assert out["is_delayed"] is True and out["is_on_time"] is False
    assert out["route"] == "Dallas -> Chicago"


def test_enrich_output_matches_bigquery_schema(clean_raw):
    rec, _ = normalize_shipment(clean_raw)
    out = enrich_shipment(rec)
    assert set(out) == {f["name"] for f in load_bq_fields("shipments_curated")}


def test_undelivered_shipment_has_null_on_time(clean_raw):
    clean_raw.update(shipment_status="In Transit", actual_delivery_date="", delay_reason="")
    rec, _ = normalize_shipment(clean_raw)
    assert validate_shipment(rec) == []
    out = enrich_shipment(rec)
    assert out["is_on_time"] is None and out["transit_days"] is None and out["is_delayed"] is False


def test_pick_best_duplicate_prefers_most_complete(clean_raw):
    a, _ = normalize_shipment(clean_raw)
    b = dict(a, warehouse_id=None)
    assert pick_best_duplicate([b, a])["warehouse_id"] == "WH016"
    assert pick_best_duplicate([a, b])["warehouse_id"] == "WH016"


def test_event_validation_and_cleaning():
    evt = {"event_id": "e1", "shipment_id": "shp000001", "event_type": "DELIVERED",
           "event_timestamp": "2026-11-28T15:00:00Z", "latitude": 32.7, "longitude": -96.8}
    assert validate_event(evt) == []
    out = clean_event(evt)
    assert out["shipment_id"] == "SHP000001"
    assert out["event_timestamp"].startswith("2026-11-28T15:00:00")
    assert {f["name"] for f in load_bq_fields("shipment_events")} == set(out)


@pytest.mark.parametrize("patch", [{"event_type": "TELEPORTED"}, {"shipment_id": None},
                                   {"event_timestamp": "yesterday"}, {"latitude": 123.0}])
def test_bad_events_rejected(patch):
    evt = {"event_id": "e1", "shipment_id": "SHP1", "event_type": "DELIVERED", "event_timestamp": "2026-11-28T15:00:00Z"}
    evt.update(patch)
    assert validate_event(evt)
