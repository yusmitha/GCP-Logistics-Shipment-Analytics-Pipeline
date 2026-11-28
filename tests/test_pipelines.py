"""End-to-end tests of the Beam pipelines on the DirectRunner (no GCP needed)."""

import csv
import glob
import json
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms.window import TimestampedValue

import generate_shipments
from pipelines.batch import shipments_batch_pipeline as batch
from pipelines.streaming.shipment_events_pipeline import CountEventsPerWindow, ParseValidateEvent


def _write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=generate_shipments.FIELDS)
        w.writeheader()
        w.writerows(rows)


def _read_jsonl(pattern):
    out = []
    for f in glob.glob(pattern):
        with open(f, encoding="utf-8") as fh:
            out.extend(json.loads(line) for line in fh)
    return out


def test_batch_pipeline_reconciles_with_injected_defects(tmp_path):
    from datetime import date

    rows, manifest = generate_shipments.generate(
        rows=3000, seed=1, start=date(2026, 1, 1), end=date(2026, 6, 30), dup_rate=0.02, fixable_rate=0.05, fatal_rate=0.04
    )
    raw = tmp_path / "shipments.csv"
    _write_csv(raw, rows)
    out = tmp_path / "out"

    batch.run(["--input", str(raw), "--output_mode", "local", "--output", str(out), "--runner", "DirectRunner"])

    curated = _read_jsonl(str(out / "curated-*.jsonl"))
    rejected = _read_jsonl(str(out / "rejected-*.jsonl"))
    assert len(rejected) == manifest["fatal_defects_total"]
    assert len(curated) == manifest["expected_valid_unique_shipments"]
    assert len({r["shipment_id"] for r in curated}) == len(curated)
    assert len(rows) == len(curated) + len(rejected) + manifest["duplicate_rows"]


def test_dedupe_transform_keeps_one_per_id():
    recs = [
        {"shipment_id": "SHP000001", "warehouse_id": None},
        {"shipment_id": "SHP000001", "warehouse_id": "WH001"},
        {"shipment_id": "SHP000002", "warehouse_id": "WH002"},
    ]
    with TestPipeline() as p:
        out = p | beam.Create(recs) | batch.DedupeByShipmentId() | beam.Map(lambda r: (r["shipment_id"], r["warehouse_id"]))
        assert_that(out, equal_to([("SHP000001", "WH001"), ("SHP000002", "WH002")]))


def test_streaming_parse_routes_bad_events_to_dead_letter():
    good = json.dumps({"event_id": "e1", "shipment_id": "SHP000001", "event_type": "PICKED_UP",
                       "event_timestamp": "2026-11-28T15:00:05Z"}).encode()
    bad_type = json.dumps({"event_id": "e2", "shipment_id": "SHP000001", "event_type": "TELEPORTED",
                           "event_timestamp": "2026-11-28T15:00:06Z"}).encode()
    with TestPipeline() as p:
        routed = p | beam.Create([good, bad_type, b"{not json"]) | beam.ParDo(ParseValidateEvent()).with_outputs("invalid", main="valid")
        assert_that(routed.valid | "ids" >> beam.Map(lambda e: e["event_id"]), equal_to(["e1"]), label="valid")
        assert_that(routed.invalid | "n" >> beam.combiners.Count.Globally(), equal_to([2]), label="invalid")


def test_streaming_window_counts():
    base = datetime(2026, 11, 28, 15, 0, tzinfo=timezone.utc).timestamp()
    events = [("PICKED_UP", 5), ("PICKED_UP", 30), ("DELIVERED", 45), ("PICKED_UP", 70)]  # seconds after 15:00
    with TestPipeline() as p:
        out = (
            p
            | beam.Create(events)
            | beam.Map(lambda e: TimestampedValue({"event_type": e[0]}, base + e[1]))
            | CountEventsPerWindow()
            | beam.Map(lambda r: (r["window_start"][11:16], r["event_type"], r["event_count"]))
        )
        assert_that(out, equal_to([("15:00", "PICKED_UP", 2), ("15:00", "DELIVERED", 1), ("15:01", "PICKED_UP", 1)]))
