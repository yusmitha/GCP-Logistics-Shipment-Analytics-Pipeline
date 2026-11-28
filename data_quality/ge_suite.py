"""Great Expectations (GX Core 1.x) suite for the curated shipments table.

Runs against a pandas DataFrame, so it works on the local JSONL output and on
a BigQuery extract (``bigquery.Client().query(...).to_dataframe()``).
"""

from __future__ import annotations

import os

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")

import great_expectations as gx
import pandas as pd

from pipelines.common.schema import (
    MAX_WEIGHT_KG,
    VALID_CARRIERS,
    VALID_REGIONS,
    VALID_SERVICE_TYPES,
    VALID_STATUSES,
)


def build_suite() -> gx.ExpectationSuite:
    E = gx.expectations
    suite = gx.ExpectationSuite(name="shipments_curated")
    for exp in [
        E.ExpectColumnValuesToBeUnique(column="shipment_id"),
        E.ExpectColumnValuesToMatchRegex(column="shipment_id", regex=r"^SHP\d{6,}$"),
        *[E.ExpectColumnValuesToNotBeNull(column=c) for c in
          ("customer_id", "origin_city", "destination_city", "shipment_date", "carrier", "region", "shipping_cost")],
        E.ExpectColumnValuesToBeInSet(column="shipment_status", value_set=sorted(VALID_STATUSES)),
        E.ExpectColumnValuesToBeInSet(column="service_type", value_set=sorted(VALID_SERVICE_TYPES)),
        E.ExpectColumnValuesToBeInSet(column="carrier", value_set=sorted(VALID_CARRIERS)),
        E.ExpectColumnValuesToBeInSet(column="region", value_set=sorted(VALID_REGIONS)),
        E.ExpectColumnValuesToBeBetween(column="package_weight_kg", min_value=0, max_value=MAX_WEIGHT_KG, strict_min=True),
        E.ExpectColumnValuesToBeBetween(column="shipping_cost", min_value=0),
        E.ExpectColumnValuesToBeBetween(column="transit_days", min_value=0, max_value=30),
        # Business SLO-style expectation: at least 80% of delivered shipments on time.
        E.ExpectColumnMeanToBeBetween(column="on_time_numeric", min_value=0.80, max_value=1.0),
    ]:
        suite.add_expectation(exp)
    return suite


def validate_dataframe(df: pd.DataFrame):
    """Validate ``df`` and return the GX ExpectationSuiteValidationResult."""
    df = df.copy()
    df["on_time_numeric"] = df["is_on_time"].map({True: 1.0, False: 0.0})  # NaN for undelivered -> ignored by mean

    context = gx.get_context(mode="ephemeral")
    try:  # keep CI / Airflow logs readable
        from great_expectations.data_context.types.base import ProgressBarsConfig

        context.variables.progress_bars = ProgressBarsConfig(globally=False)
    except Exception:  # noqa: BLE001 - cosmetic only
        pass
    source = context.data_sources.add_pandas("local_pandas")
    asset = source.add_dataframe_asset(name="shipments_curated")
    batch_def = asset.add_batch_definition_whole_dataframe("full_table")
    suite = context.suites.add(build_suite())
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})
    return batch.validate(suite)


def summarize(result) -> list[dict]:
    rows = []
    for r in result.results:
        cfg = r.expectation_config
        rows.append({
            "expectation": cfg.type,
            "column": cfg.kwargs.get("column"),
            "success": bool(r.success),
            "unexpected_count": r.result.get("unexpected_count"),
            "observed_value": r.result.get("observed_value"),
        })
    return rows
