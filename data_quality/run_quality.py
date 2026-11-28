"""Run all data-quality checks on the batch pipeline's local output and write a report.

    python -m data_quality.run_quality --raw data/raw/shipments.csv ^
        --processed data/processed/shipments --report results/data_quality_report.json

Exits with code 1 if any error-severity check fails (so CI / Airflow fail loudly).
"""

from __future__ import annotations

import argparse
import glob
import json
import sys
from pathlib import Path

import pandas as pd

from data_quality.checks import curated_checks, failed, reconciliation_checks


def read_jsonl(pattern: str) -> pd.DataFrame:
    files = sorted(glob.glob(pattern))
    if not files:
        raise FileNotFoundError(pattern)
    return pd.concat([pd.read_json(f, lines=True, dtype=False) for f in files], ignore_index=True)


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--raw", type=Path, required=True)
    p.add_argument("--processed", type=Path, required=True)
    p.add_argument("--report", type=Path, default=Path("results/data_quality_report.json"))
    p.add_argument("--skip-ge", action="store_true", help="skip the Great Expectations suite")
    args = p.parse_args(argv)

    curated = read_jsonl(str(args.processed / "curated-*.jsonl"))
    try:
        rejected = read_jsonl(str(args.processed / "rejected-*.jsonl"))
    except FileNotFoundError:
        rejected = pd.DataFrame()
    with open(args.raw, encoding="utf-8") as fh:
        raw_rows = sum(1 for _ in fh) - 1
    manifest_path = args.raw.with_suffix(".manifest.json")
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None

    results = curated_checks(curated) + reconciliation_checks(raw_rows, len(curated), len(rejected), manifest)
    report = {"custom_checks": [r.to_dict() for r in results]}

    ge_ok = True
    if not args.skip_ge:
        from data_quality.ge_suite import summarize, validate_dataframe

        ge_result = validate_dataframe(curated)
        ge_ok = bool(ge_result.success)
        report["great_expectations"] = {"success": ge_ok, "results": summarize(ge_result)}

    if len(rejected):
        reasons = rejected["errors"].explode().str.split(":").str[0].value_counts()
        report["rejection_reasons_by_field"] = reasons.to_dict()

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    for r in results:
        print(f"[{'PASS' if r.passed else 'FAIL' if r.severity == 'error' else 'WARN'}] {r.name}: {r.observed} (expected {r.expected})")
    if not args.skip_ge:
        print(f"[{'PASS' if ge_ok else 'FAIL'}] great_expectations suite ({len(report['great_expectations']['results'])} expectations)")
    print(f"Report written to {args.report}")
    return 1 if failed(results) or not ge_ok else 0


if __name__ == "__main__":
    sys.exit(main())
