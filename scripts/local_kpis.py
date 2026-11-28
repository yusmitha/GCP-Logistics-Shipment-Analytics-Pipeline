"""Compute the headline dashboard KPIs from the local batch output (mirrors sql/04_kpi_views.sql).

    python scripts/local_kpis.py --processed data/processed/shipments --out results

Writes results/kpi_summary.json plus CSVs you can load into Power BI before
BigQuery is set up.
"""

from __future__ import annotations

import argparse
import glob
import json
from pathlib import Path

import pandas as pd


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--processed", type=Path, default=Path("data/processed/shipments"))
    p.add_argument("--out", type=Path, default=Path("results"))
    args = p.parse_args()

    files = sorted(glob.glob(str(args.processed / "curated-*.jsonl")))
    df = pd.concat([pd.read_json(f, lines=True, dtype=False) for f in files], ignore_index=True)
    df["shipment_date"] = pd.to_datetime(df["shipment_date"])
    df["month"] = df["shipment_date"].dt.to_period("M").astype(str)
    delivered = df[df["shipment_status"] == "Delivered"]

    summary = {
        "shipments": int(len(df)),
        "delivered": int(len(delivered)),
        "on_time_rate": round(float(delivered["is_on_time"].astype(bool).mean()), 4),
        "delayed_shipments": int(df["is_delayed"].sum()),
        "exceptions": int((df["shipment_status"] == "Exception").sum()),
        "avg_transit_days": round(float(delivered["transit_days"].mean()), 2),
        "revenue_usd": round(float(df["shipping_cost"].sum()), 2),
        "date_range": [df["shipment_date"].min().date().isoformat(), df["shipment_date"].max().date().isoformat()],
        "on_time_rate_by_carrier": delivered.groupby("carrier")["is_on_time"].mean().astype(float).round(4).to_dict(),
        "on_time_rate_by_service": delivered.groupby("service_type")["is_on_time"].mean().astype(float).round(4).to_dict(),
        "on_time_rate_by_region": delivered.groupby("region")["is_on_time"].mean().astype(float).round(4).to_dict(),
        "top_delay_reasons": df[df["is_delayed"] & df["delay_reason"].notna()]["delay_reason"].value_counts().to_dict(),
    }

    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "kpi_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    monthly = (
        df.groupby(["month", "region", "carrier"])
        .agg(shipments=("shipment_id", "count"),
             delivered=("shipment_status", lambda s: int((s == "Delivered").sum())),
             on_time=("is_on_time", lambda s: int((s == True).sum())),  # noqa: E712 - NaN-safe
             delayed=("is_delayed", "sum"),
             revenue=("shipping_cost", "sum"))
        .reset_index()
    )
    monthly["on_time_rate"] = (monthly["on_time"] / monthly["delivered"]).round(4)
    monthly.to_csv(args.out / "monthly_region_carrier_kpis.csv", index=False)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
