"""Optional tests: skipped automatically when PySpark / Java / Airflow aren't installed."""

import os
import shutil
from datetime import date
from pathlib import Path

import pytest

import generate_shipments
from pipelines.common.transforms import enrich_shipment, normalize_shipment, validate_shipment

ROOT = Path(__file__).resolve().parent.parent


def test_spark_route_metrics():
    pyspark = pytest.importorskip("pyspark")
    if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
        pytest.skip("Java not installed; PySpark needs Java 17")
    from pyspark.sql import SparkSession

    from pipelines.spark.route_performance import carrier_monthly_scorecard, route_metrics

    rows, _ = generate_shipments.generate(4000, 2, date(2026, 1, 1), date(2026, 3, 31), 0.0, 0.0, 0.0)
    recs = []
    for r in rows:
        rec, err = normalize_shipment(r)
        if not err and not validate_shipment(rec):
            recs.append(enrich_shipment(rec))

    spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    try:
        df = spark.createDataFrame(recs)
        routes = route_metrics(df, min_shipments=1).collect()
        assert routes
        assert all(0 <= r["on_time_rate"] <= 1 for r in routes)
        cards = carrier_monthly_scorecard(df).collect()
        assert {c["carrier"] for c in cards} == {"Carrier A", "Carrier B", "Carrier C", "Carrier D"}
    finally:
        spark.stop()
    assert pyspark


def test_airflow_dag_imports_without_errors():
    pytest.importorskip("airflow")
    pytest.importorskip("airflow.providers.google")
    pytest.importorskip("airflow.providers.apache.beam")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(ROOT / "airflow" / "dags"))
    assert bag.import_errors == {}
    dag = bag.dags.get("logistics_shipment_daily")
    assert dag is not None and len(dag.tasks) >= 6
