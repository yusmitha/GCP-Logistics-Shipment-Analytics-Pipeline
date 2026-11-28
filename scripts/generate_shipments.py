"""Generate a realistic synthetic shipment dataset with deliberate data-quality defects.

Usage (PowerShell or bash):
    python scripts/generate_shipments.py --rows 100000 --seed 42 --out data/raw/shipments.csv

Besides the CSV, a ``<out>.manifest.json`` is written that records exactly how
many defects of each kind were injected. Tests and the reconciliation report use
it to prove the pipeline caught what it should have caught.

This is synthetic data. It is not FedEx data and contains no real customers.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
from datetime import date, timedelta
from pathlib import Path

# city, region, latitude, longitude
CITIES = [
    ("New York", "Northeast", 40.71, -74.01),
    ("Boston", "Northeast", 42.36, -71.06),
    ("Philadelphia", "Northeast", 39.95, -75.17),
    ("Pittsburgh", "Northeast", 40.44, -79.99),
    ("Newark", "Northeast", 40.74, -74.17),
    ("Atlanta", "Southeast", 33.75, -84.39),
    ("Miami", "Southeast", 25.76, -80.19),
    ("Charlotte", "Southeast", 35.23, -80.84),
    ("Memphis", "Southeast", 35.15, -90.05),
    ("Nashville", "Southeast", 36.16, -86.78),
    ("Chicago", "Midwest", 41.88, -87.63),
    ("Detroit", "Midwest", 42.33, -83.05),
    ("Minneapolis", "Midwest", 44.98, -93.27),
    ("Indianapolis", "Midwest", 39.77, -86.16),
    ("Kansas City", "Midwest", 39.10, -94.58),
    ("Dallas", "Southwest", 32.78, -96.80),
    ("Houston", "Southwest", 29.76, -95.37),
    ("Plano", "Southwest", 33.02, -96.70),
    ("Phoenix", "Southwest", 33.45, -112.07),
    ("San Antonio", "Southwest", 29.42, -98.49),
    ("Los Angeles", "West", 34.05, -118.24),
    ("San Francisco", "West", 37.77, -122.42),
    ("Seattle", "West", 47.61, -122.33),
    ("Denver", "West", 39.74, -104.99),
    ("Salt Lake City", "West", 40.76, -111.89),
]
WAREHOUSES = {c[0]: f"WH{i + 1:03d}" for i, c in enumerate(CITIES)}

SERVICES = {  # weight share, base cost, cost per kg, typical weight range (kg)
    "Ground": (0.55, 7.50, 0.85, (0.2, 30)),
    "Express": (0.25, 14.00, 1.60, (0.1, 20)),
    "Overnight": (0.12, 24.00, 2.40, (0.1, 10)),
    "Freight": (0.08, 85.00, 0.35, (70, 1500)),
}
CARRIERS = {"Carrier A": 0.06, "Carrier B": 0.09, "Carrier C": 0.12, "Carrier D": 0.16}  # base delay prob.
DELAY_REASONS = ["Weather", "Mechanical", "Address Issue", "Capacity", "Sorting Error"]

FIELDS = [
    "shipment_id", "customer_id", "origin_city", "destination_city", "shipment_date",
    "expected_delivery_date", "actual_delivery_date", "shipment_status", "service_type",
    "package_weight_kg", "shipping_cost", "distance_miles", "carrier", "delay_reason",
    "region", "warehouse_id",
]


def haversine_miles(a, b) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (a[2], a[3], b[2], b[3]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 3958.8 * 2 * math.asin(math.sqrt(h))


def expected_transit_days(service: str, miles: float) -> int:
    if service == "Overnight":
        return 1
    if service == "Express":
        return 1 if miles < 600 else 2
    if service == "Ground":
        return min(5, 1 + int(miles // 500))
    return min(7, 2 + int(miles // 400))  # Freight


def random_ship_date(rng: random.Random, start: date, end: date) -> date:
    """Uniform over the range, with extra volume in Nov-Dec (peak season) and fewer Sundays."""
    span = (end - start).days
    while True:
        d = start + timedelta(days=rng.randint(0, span))
        weight = 1.0
        if d.month in (11, 12):
            weight = 1.6
        if d.weekday() == 6:
            weight *= 0.35
        if rng.random() < weight / 1.6:
            return d


def make_clean_row(i: int, rng: random.Random, start: date, end: date, n_customers: int) -> dict:
    origin, dest = rng.sample(CITIES, 2)
    miles = haversine_miles(origin, dest) * rng.uniform(1.12, 1.25)  # road vs straight-line
    service = rng.choices(list(SERVICES), weights=[s[0] for s in SERVICES.values()])[0]
    _, base, per_kg, (wmin, wmax) = SERVICES[service]
    weight = round(rng.uniform(wmin, wmax) if service == "Freight" else rng.lognormvariate(math.log(3), 0.8), 2)
    weight = max(wmin, min(weight, wmax))
    cost = round(base + weight * per_kg + miles * 0.004 * (2 if service == "Overnight" else 1), 2)
    carrier = rng.choice(list(CARRIERS))

    ship = random_ship_date(rng, start, end)
    exp = ship + timedelta(days=expected_transit_days(service, miles))

    delay_p = CARRIERS[carrier]
    if ship.month in (12, 1, 2) and origin[1] in ("Northeast", "Midwest"):
        delay_p += 0.08
    if ship.month in (11, 12):
        delay_p += 0.04
    if service == "Freight":
        delay_p += 0.03

    age_days = (end - ship).days
    actual, reason = None, None
    if age_days < (exp - ship).days + 1 and rng.random() < 0.85:
        status = rng.choice(["In Transit", "In Transit", "Out for Delivery"])
    else:
        r = rng.random()
        if r < 0.010:
            status = "Cancelled"
        elif r < 0.025:
            status = "Returned"
            reason = "Address Issue"
        elif r < 0.045:
            status = "Exception"
            reason = rng.choice(DELAY_REASONS)
        else:
            status = "Delivered"
            if rng.random() < delay_p:
                reason = "Weather" if ship.month in (12, 1, 2) and rng.random() < 0.5 else rng.choice(DELAY_REASONS)
                actual = exp + timedelta(days=rng.choices([1, 2, 3, 4], weights=[55, 25, 13, 7])[0])
            elif service == "Ground" and (exp - ship).days > 1 and rng.random() < 0.08:
                actual = exp - timedelta(days=1)
            else:
                actual = exp

    return {
        "shipment_id": f"SHP{i:06d}",
        "customer_id": f"CUST{rng.randint(1, n_customers):05d}",
        "origin_city": origin[0],
        "destination_city": dest[0],
        "shipment_date": ship.isoformat(),
        "expected_delivery_date": exp.isoformat(),
        "actual_delivery_date": actual.isoformat() if actual else "",
        "shipment_status": status,
        "service_type": service,
        "package_weight_kg": f"{weight:.2f}",
        "shipping_cost": f"{cost:.2f}",
        "distance_miles": str(int(round(miles))),
        "carrier": carrier,
        "delay_reason": reason or "",
        "region": origin[1],
        "warehouse_id": WAREHOUSES[origin[0]],
    }


# --------------------------------------------------------------------------- #
# Defect injection
# --------------------------------------------------------------------------- #
def inject_format_inconsistency(row: dict, rng: random.Random) -> None:
    """Defects the pipeline is expected to FIX (record should survive)."""
    kind = rng.choice(["status_case", "weight_unit", "cost_symbol", "us_date", "city_spacing"])
    if kind == "status_case":
        row["shipment_status"] = rng.choice([row["shipment_status"].lower(), row["shipment_status"].upper().replace(" ", "_")])
    elif kind == "weight_unit":
        row["package_weight_kg"] = f"{row['package_weight_kg']}kg"
    elif kind == "cost_symbol":
        row["shipping_cost"] = f"${row['shipping_cost']}"
    elif kind == "us_date":
        y, m, d = row["shipment_date"].split("-")
        row["shipment_date"] = f"{m}/{d}/{y}"
    else:
        row["origin_city"] = f"  {row['origin_city'].lower()} "


def inject_fatal_defect(row: dict, rng: random.Random) -> str:
    """Defects the pipeline is expected to REJECT. Returns the defect kind."""
    kind = rng.choice(["missing_required", "invalid_date", "date_order", "negative_weight", "bad_status"])
    if kind == "missing_required":
        row[rng.choice(["customer_id", "carrier", "region", "package_weight_kg", "destination_city"])] = ""
    elif kind == "invalid_date":
        row["expected_delivery_date"] = rng.choice(["2026-02-30", "2025-13-01", "not_a_date"])
    elif kind == "date_order":
        ship = date.fromisoformat(row["shipment_date"])
        row["expected_delivery_date"] = (ship - timedelta(days=rng.randint(1, 5))).isoformat()
    elif kind == "negative_weight":
        row["package_weight_kg"] = f"-{row['package_weight_kg']}"
    else:
        row["shipment_status"] = rng.choice(["Lost??", "Pending Review", "UNKNOWN"])
    return kind


def generate(rows: int, seed: int, start: date, end: date, dup_rate: float, fixable_rate: float, fatal_rate: float):
    rng = random.Random(seed)
    n_customers = max(100, rows // 8)
    data = [make_clean_row(i + 1, rng, start, end, n_customers) for i in range(rows)]

    manifest = {"seed": seed, "unique_shipments": rows, "fixable_format_defects": 0, "fatal_defects": {}, "duplicate_rows": 0}
    fatal_ids = set()
    for row in data:
        r = rng.random()
        if r < fatal_rate:
            kind = inject_fatal_defect(row, rng)
            manifest["fatal_defects"][kind] = manifest["fatal_defects"].get(kind, 0) + 1
            fatal_ids.add(row["shipment_id"])
        elif r < fatal_rate + fixable_rate:
            inject_format_inconsistency(row, rng)
            manifest["fixable_format_defects"] += 1

    # Duplicates: re-send a clean shipment, sometimes with an empty optional field
    # (simulates a late re-transmission from an upstream system).
    clean_pool = [r for r in data if r["shipment_id"] not in fatal_ids]
    dupes = []
    for original in rng.sample(clean_pool, int(rows * dup_rate)):
        dup = dict(original)
        if rng.random() < 0.5:
            dup["warehouse_id"] = ""
        dupes.append(dup)
    manifest["duplicate_rows"] = len(dupes)

    data.extend(dupes)
    rng.shuffle(data)
    manifest["total_rows"] = len(data)
    manifest["fatal_defects_total"] = sum(manifest["fatal_defects"].values())
    manifest["expected_valid_unique_shipments"] = rows - manifest["fatal_defects_total"]
    return data, manifest


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rows", type=int, default=100_000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--start", type=date.fromisoformat, default=date(2025, 1, 1))
    p.add_argument("--end", type=date.fromisoformat, default=date(2026, 10, 31))
    p.add_argument("--dup-rate", type=float, default=0.015)
    p.add_argument("--fixable-rate", type=float, default=0.03)
    p.add_argument("--fatal-rate", type=float, default=0.02)
    p.add_argument("--out", type=Path, default=Path("data/raw/shipments.csv"))
    args = p.parse_args()

    rows, manifest = generate(args.rows, args.seed, args.start, args.end, args.dup_rate, args.fixable_rate, args.fatal_rate)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    manifest_path = args.out.with_suffix(".manifest.json")
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Wrote {len(rows):,} rows to {args.out}")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
