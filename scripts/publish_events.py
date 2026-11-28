"""Simulate real-time shipment tracking events and publish them to Pub/Sub.

Each shipment sampled from the raw CSV emits an ordered event sequence
(CREATED -> PICKED_UP -> ARRIVED/DEPARTED facility ... -> DELIVERED or EXCEPTION).
About 2% of events are deliberately malformed so the streaming dead-letter path
gets exercised, and ~3% arrive out of order / late.

Dry run (no GCP, writes JSON lines):
    python scripts/publish_events.py --shipments 200 --dry-run data/raw/events_sample.jsonl

Publish to Pub/Sub:
    gcloud auth application-default login
    python scripts/publish_events.py --project YOUR_PROJECT --topic shipment-events --shipments 500 --rate 50
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from generate_shipments import CITIES  # noqa: E402

CITY_COORDS = {c[0]: (c[2], c[3]) for c in CITIES}
EXCEPTION_CODES = ["WEATHER_DELAY", "ADDRESS_NOT_FOUND", "DAMAGED", "CUSTOMS_HOLD", "MISSED_CONNECTION"]


def load_shipments(path: Path, n: int, rng: random.Random) -> list[dict]:
    with open(path, newline="", encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh) if r["origin_city"].strip() in CITY_COORDS and r["destination_city"] in CITY_COORDS]
    return rng.sample(rows, min(n, len(rows)))


def event_sequence(ship: dict, start: datetime, rng: random.Random) -> list[dict]:
    origin, dest = ship["origin_city"].strip().title(), ship["destination_city"]
    hub = rng.choice([c[0] for c in CITIES if c[0] not in (origin, dest)])
    steps = [("CREATED", origin), ("PICKED_UP", origin), ("ARRIVED_AT_FACILITY", hub), ("DEPARTED_FACILITY", hub),
             ("ARRIVED_AT_FACILITY", dest), ("OUT_FOR_DELIVERY", dest)]
    final = "EXCEPTION" if rng.random() < 0.06 else "DELIVERED"
    steps.append((final, dest))

    ts = start
    events = []
    for event_type, city in steps:
        ts += timedelta(seconds=rng.randint(1, 20))
        lat, lon = CITY_COORDS[city]
        events.append({
            "event_id": str(uuid.uuid4()),
            "shipment_id": ship["shipment_id"],
            "event_type": event_type,
            "event_timestamp": ts.isoformat().replace("+00:00", "Z"),
            "facility_city": city,
            "carrier": ship["carrier"],
            "latitude": round(lat + rng.uniform(-0.05, 0.05), 5),
            "longitude": round(lon + rng.uniform(-0.05, 0.05), 5),
            "exception_code": rng.choice(EXCEPTION_CODES) if event_type == "EXCEPTION" else None,
        })
    return events


def corrupt(evt: dict, rng: random.Random) -> dict | str:
    kind = rng.choice(["missing_id", "bad_type", "bad_ts", "not_json", "bad_lat"])
    evt = dict(evt)
    if kind == "missing_id":
        evt["shipment_id"] = None
    elif kind == "bad_type":
        evt["event_type"] = "TELEPORTED"
    elif kind == "bad_ts":
        evt["event_timestamp"] = "yesterday-ish"
    elif kind == "bad_lat":
        evt["latitude"] = 123.4
    else:
        return "{this is not json"
    return evt


def build_stream(shipments, rng, bad_rate, late_rate):
    now = datetime.now(timezone.utc)
    stream = []
    for i, s in enumerate(shipments):
        for evt in event_sequence(s, now + timedelta(seconds=i * 2), rng):
            if rng.random() < late_rate:  # arrives late: event time 2-4 min in the past
                evt["event_timestamp"] = (now - timedelta(seconds=rng.randint(120, 240))).isoformat().replace("+00:00", "Z")
            stream.append(corrupt(evt, rng) if rng.random() < bad_rate else evt)
    return stream


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", type=Path, default=Path("data/raw/shipments.csv"))
    p.add_argument("--shipments", type=int, default=200)
    p.add_argument("--project")
    p.add_argument("--topic", default="shipment-events")
    p.add_argument("--rate", type=float, default=20.0, help="events per second")
    p.add_argument("--bad-rate", type=float, default=0.02)
    p.add_argument("--late-rate", type=float, default=0.03)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--dry-run", type=Path, help="write events to this JSONL file instead of publishing")
    args = p.parse_args()

    rng = random.Random(args.seed)
    stream = build_stream(load_shipments(args.input, args.shipments, rng), rng, args.bad_rate, args.late_rate)

    if args.dry_run:
        args.dry_run.parent.mkdir(parents=True, exist_ok=True)
        with open(args.dry_run, "w", encoding="utf-8") as fh:
            for evt in stream:
                fh.write((evt if isinstance(evt, str) else json.dumps(evt)) + "\n")
        print(f"Wrote {len(stream):,} events to {args.dry_run}")
        return

    if not args.project:
        p.error("--project is required unless --dry-run is used")
    from google.cloud import pubsub_v1  # imported here so dry runs need no GCP libs

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project, args.topic)
    futures = []
    for i, evt in enumerate(stream, 1):
        if isinstance(evt, str):
            data, ts = evt.encode(), datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        else:
            data = json.dumps(evt).encode()
            ts = evt["event_timestamp"] if "ish" not in str(evt["event_timestamp"]) else datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        # Attribute drives Beam event-time (timestamp_attribute="event_timestamp"); must be RFC 3339.
        futures.append(publisher.publish(topic_path, data, event_timestamp=ts))
        if i % 100 == 0:
            print(f"published {i:,}/{len(stream):,}")
        time.sleep(1 / args.rate)
    for f in futures:
        f.result()
    print(f"Done: published {len(stream):,} events to {topic_path}")


if __name__ == "__main__":
    main()
