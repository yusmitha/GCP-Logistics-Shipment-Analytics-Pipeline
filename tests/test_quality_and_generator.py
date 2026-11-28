from datetime import date

import pandas as pd
import pytest

import generate_shipments
from data_quality.checks import curated_checks, failed, reconciliation_checks
from pipelines.common.transforms import enrich_shipment, normalize_shipment, validate_shipment


@pytest.fixture(scope="module")
def generated():
    return generate_shipments.generate(2000, 3, date(2026, 1, 1), date(2026, 6, 30), 0.02, 0.05, 0.03)


def test_generator_is_deterministic():
    a, _ = generate_shipments.generate(200, 9, date(2026, 1, 1), date(2026, 3, 31), 0.0, 0.0, 0.0)
    b, _ = generate_shipments.generate(200, 9, date(2026, 1, 1), date(2026, 3, 31), 0.0, 0.0, 0.0)
    assert a == b


def test_generator_manifest_adds_up(generated):
    rows, m = generated
    assert m["total_rows"] == len(rows) == m["unique_shipments"] + m["duplicate_rows"]
    assert m["expected_valid_unique_shipments"] == m["unique_shipments"] - m["fatal_defects_total"]


def test_clean_generated_rows_all_validate():
    rows, _ = generate_shipments.generate(3000, 5, date(2025, 1, 1), date(2026, 10, 31), 0.0, 0.0, 0.0)
    for row in rows:
        rec, errors = normalize_shipment(row)
        errors += validate_shipment(rec)
        assert errors == [], (row, errors)


def _curated_df(rows):
    out = []
    for row in rows:
        rec, errors = normalize_shipment(row)
        if not errors and not validate_shipment(rec):
            out.append(enrich_shipment(rec))
    return pd.DataFrame(out)


def test_curated_checks_pass_on_clean_data():
    rows, _ = generate_shipments.generate(1000, 11, date(2026, 1, 1), date(2026, 6, 30), 0.0, 0.0, 0.0)
    assert failed(curated_checks(_curated_df(rows))) == []


def test_curated_checks_catch_duplicates_and_nulls():
    rows, _ = generate_shipments.generate(500, 12, date(2026, 1, 1), date(2026, 6, 30), 0.0, 0.0, 0.0)
    df = _curated_df(rows)
    df = pd.concat([df, df.head(3)], ignore_index=True)
    df.loc[0, "carrier"] = None
    names = {r.name for r in failed(curated_checks(df))}
    assert {"unique_shipment_id", "not_null_carrier"} <= names


def test_reconciliation_flags_missing_rows():
    manifest = {"fatal_defects_total": 10, "expected_valid_unique_shipments": 980, "duplicate_rows": 20}
    assert failed(reconciliation_checks(1010, 980, 10, manifest)) == []
    assert {r.name for r in failed(reconciliation_checks(1010, 970, 10, manifest))} >= {"curated_matches_expected_unique"}


def test_great_expectations_suite_passes_on_clean_data():
    pytest.importorskip("great_expectations")
    from data_quality.ge_suite import validate_dataframe

    rows, _ = generate_shipments.generate(1500, 21, date(2026, 1, 1), date(2026, 6, 30), 0.0, 0.0, 0.0)
    assert validate_dataframe(_curated_df(rows)).success
