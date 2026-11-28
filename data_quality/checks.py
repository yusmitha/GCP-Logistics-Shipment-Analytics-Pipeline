"""Custom data-quality checks and source-to-target reconciliation (pandas).

These complement the Great Expectations suite in ``ge_suite.py``: GE covers
column-level expectations, while these cover cross-dataset rules such as
"rows in = rows out + rejected + duplicates" that GE does not express well.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import pandas as pd

from pipelines.common.schema import VALID_STATUSES


@dataclass
class CheckResult:
    name: str
    passed: bool
    observed: object
    expected: str
    severity: str = "error"  # "error" fails the run, "warn" is reported only

    def to_dict(self) -> dict:
        d = asdict(self)
        d["observed"] = str(d["observed"])
        return d


def curated_checks(df: pd.DataFrame, max_delay_rate: float = 0.30) -> list[CheckResult]:
    results = []
    dupes = int(df["shipment_id"].duplicated().sum())
    results.append(CheckResult("unique_shipment_id", dupes == 0, dupes, "0 duplicate shipment_id"))

    for col in ("shipment_id", "customer_id", "shipment_date", "carrier", "region", "shipping_cost"):
        nulls = int(df[col].isna().sum())
        results.append(CheckResult(f"not_null_{col}", nulls == 0, nulls, "0 nulls"))

    bad_status = int((~df["shipment_status"].isin(VALID_STATUSES)).sum())
    results.append(CheckResult("accepted_values_status", bad_status == 0, bad_status, "0 unknown statuses"))

    ship = pd.to_datetime(df["shipment_date"])
    exp = pd.to_datetime(df["expected_delivery_date"])
    act = pd.to_datetime(df["actual_delivery_date"])
    order_violations = int(((exp < ship) | (act < ship)).sum())
    results.append(CheckResult("date_order", order_violations == 0, order_violations, "expected/actual >= shipment_date"))

    delivered = df["shipment_status"] == "Delivered"
    missing_actual = int((delivered & act.isna()).sum())
    results.append(CheckResult("delivered_has_actual_date", missing_actual == 0, missing_actual, "0"))

    delay_rate = round(float(df.loc[delivered, "is_delayed"].mean()), 4) if delivered.any() else 0.0
    results.append(
        CheckResult("delay_rate_within_bounds", delay_rate <= max_delay_rate, delay_rate, f"<= {max_delay_rate}", "warn")
    )
    return results


def reconciliation_checks(raw_rows: int, curated_rows: int, rejected_rows: int, manifest: dict | None = None) -> list[CheckResult]:
    """Every raw row must be accounted for: curated + rejected + duplicates removed == raw."""
    duplicates_removed = raw_rows - curated_rows - rejected_rows
    results = [
        CheckResult(
            "row_accounting",
            duplicates_removed >= 0,
            f"raw={raw_rows} curated={curated_rows} rejected={rejected_rows} dupes_removed={duplicates_removed}",
            "raw = curated + rejected + duplicates_removed",
        )
    ]
    if manifest:
        results.append(
            CheckResult(
                "rejected_matches_injected_defects",
                rejected_rows == manifest["fatal_defects_total"],
                rejected_rows,
                f"== {manifest['fatal_defects_total']} injected fatal defects",
            )
        )
        results.append(
            CheckResult(
                "curated_matches_expected_unique",
                curated_rows == manifest["expected_valid_unique_shipments"],
                curated_rows,
                f"== {manifest['expected_valid_unique_shipments']} expected valid unique shipments",
            )
        )
        results.append(
            CheckResult(
                "duplicates_removed_matches_injected",
                duplicates_removed == manifest["duplicate_rows"],
                duplicates_removed,
                f"== {manifest['duplicate_rows']} injected duplicates",
            )
        )
    return results


def failed(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if not r.passed and r.severity == "error"]
