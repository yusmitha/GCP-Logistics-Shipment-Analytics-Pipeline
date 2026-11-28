"""Daily orchestration of the batch path.

    wait_for_raw_file -> run_batch_dataflow -> merge_to_curated -> [quality checks]
        -> build_dimensional_model -> spark_route_metrics -> archive_raw_file

Works on Cloud Composer or a local Airflow (docker compose) that has a
``google_cloud_default`` connection. Configuration comes from environment
variables so nothing project-specific is hard-coded:

    GCP_PROJECT_ID, GCP_REGION (default us-central1), BQ_LOCATION (default US)
    RAW_BUCKET (default <project>-raw), DATAFLOW_BUCKET (default <project>-dataflow)
    DATAFLOW_SA (default dataflow-runner@<project>.iam.gserviceaccount.com)

SQL files are loaded with Jinja ``{% include %}``. On Composer copy ``sql/`` into
the DAGs bucket next to this file (the CI deploy job does this).
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator, BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "your-project-id")
REGION = os.environ.get("GCP_REGION", "us-central1")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "US")
RAW_BUCKET = os.environ.get("RAW_BUCKET", f"{PROJECT_ID}-raw")
DATAFLOW_BUCKET = os.environ.get("DATAFLOW_BUCKET", f"{PROJECT_ID}-dataflow")
DATAFLOW_SA = os.environ.get("DATAFLOW_SA", f"dataflow-runner@{PROJECT_ID}.iam.gserviceaccount.com")
FLEX_TEMPLATE = f"gs://{DATAFLOW_BUCKET}/templates/shipments_batch.json"
RAW_OBJECT = "shipments/ingest_date={{ ds }}/shipments.csv"

DAG_DIR = Path(__file__).resolve().parent
log = logging.getLogger(__name__)


def _on_failure(context):
    ti = context["task_instance"]
    # Shows up in Cloud Logging; a log-based alert (terraform/monitoring.tf) pages on it.
    log.error("PIPELINE_TASK_FAILED dag=%s task=%s run=%s try=%s", ti.dag_id, ti.task_id, context["run_id"], ti.try_number)


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": _on_failure,
}

with DAG(
    dag_id="logistics_shipment_daily",
    description="Raw shipment CSV -> Dataflow -> BigQuery curated -> quality gates -> marts",
    start_date=datetime(2026, 11, 1),
    schedule="0 6 * * *",  # 06:00 UTC daily
    catchup=False,  # set True (or use `airflow dags backfill`) to reprocess history
    max_active_runs=1,
    default_args=default_args,
    template_searchpath=[str(DAG_DIR), str(DAG_DIR.parent.parent)],  # Composer layout, repo layout
    tags=["logistics", "gcp", "portfolio"],
) as dag:
    wait_for_raw_file = GCSObjectExistenceSensor(
        task_id="wait_for_raw_file",
        bucket=RAW_BUCKET,
        object=RAW_OBJECT,
        mode="reschedule",  # frees the worker slot between pokes
        poke_interval=300,
        timeout=6 * 60 * 60,
    )

    run_batch_dataflow = DataflowStartFlexTemplateOperator(
        task_id="run_batch_dataflow",
        project_id=PROJECT_ID,
        location=REGION,
        wait_until_finished=True,
        body={
            "launchParameter": {
                "jobName": "shipments-batch-{{ ds_nodash }}",
                "containerSpecGcsPath": FLEX_TEMPLATE,
                "parameters": {
                    "input": f"gs://{RAW_BUCKET}/{RAW_OBJECT}",
                    "output_mode": "bigquery",
                    "bq_project": PROJECT_ID,
                },
                "environment": {
                    "serviceAccountEmail": DATAFLOW_SA,
                    "tempLocation": f"gs://{DATAFLOW_BUCKET}/temp",
                    "maxWorkers": 2,
                    "machineType": "e2-standard-2",
                    "additionalUserLabels": {"pipeline": "shipments-batch", "env": "dev"},
                },
            }
        },
    )

    merge_to_curated = BigQueryInsertJobOperator(
        task_id="merge_to_curated",
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        configuration={"query": {"query": "{% include 'sql/02_merge_staging_to_curated.sql' %}", "useLegacySql": False}},
    )

    quality_checks = [
        BigQueryCheckOperator(
            task_id=name,
            sql=f"sql/checks/{name}.sql",
            use_legacy_sql=False,
            location=BQ_LOCATION,
            retries=0,  # a failed quality gate is a data problem, not a transient error
        )
        for name in ("check_curated_integrity", "check_freshness", "check_rejection_rate")
    ]

    build_dimensional_model = BigQueryInsertJobOperator(
        task_id="build_dimensional_model",
        project_id=PROJECT_ID,
        location=BQ_LOCATION,
        configuration={"query": {"query": "{% include 'sql/03_dimensional_model.sql' %}", "useLegacySql": False}},
    )

    spark_route_metrics = DataprocCreateBatchOperator(
        task_id="spark_route_metrics",
        project_id=PROJECT_ID,
        region=REGION,
        batch_id="route-perf-{{ ds_nodash }}-{{ ti.try_number }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{DATAFLOW_BUCKET}/spark/route_performance.py",
                "args": [
                    "--input_format", "bigquery",
                    "--input", f"{PROJECT_ID}.logistics_curated.shipments",
                    "--output_format", "bigquery",
                    "--output", f"{PROJECT_ID}.logistics_analytics",
                    "--temp_bucket", DATAFLOW_BUCKET,
                ],
            },
            "runtime_config": {"version": "2.2"},
            "environment_config": {"execution_config": {"service_account": DATAFLOW_SA}},
        },
    )

    archive_raw_file = GCSToGCSOperator(
        task_id="archive_raw_file",
        source_bucket=RAW_BUCKET,
        source_object=RAW_OBJECT,
        destination_bucket=RAW_BUCKET,
        destination_object="archive/shipments/ingest_date={{ ds }}/shipments.csv",
        move_object=True,
    )

    wait_for_raw_file >> run_batch_dataflow >> merge_to_curated >> quality_checks
    quality_checks >> build_dimensional_model >> spark_route_metrics >> archive_raw_file
