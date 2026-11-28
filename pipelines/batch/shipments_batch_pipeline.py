"""Batch pipeline: raw shipment CSV (GCS or local) -> cleansed, de-duplicated, enriched records.

Flow
    ReadFromText -> ParseNormalizeValidate --valid--> DedupeByShipmentId -> Enrich -> sink
                                           \\-invalid-> dead-letter sink (quality.rejected_records)

Run locally (no GCP needed) with the DirectRunner:
    python -m pipelines.batch.shipments_batch_pipeline ^
        --input data/raw/shipments.csv --output_mode local --output data/processed/shipments

Run on Dataflow (writes to BigQuery staging table; Airflow then MERGEs into curated):
    python -m pipelines.batch.shipments_batch_pipeline ^
        --runner DataflowRunner --project YOUR_PROJECT --region us-central1 ^
        --temp_location gs://YOUR_PROJECT-dataflow/temp --staging_location gs://YOUR_PROJECT-dataflow/staging ^
        --setup_file ./setup.py --service_account_email dataflow-runner@YOUR_PROJECT.iam.gserviceaccount.com ^
        --input gs://YOUR_PROJECT-raw/shipments/ingest_date=2026-11-28/*.csv ^
        --output_mode bigquery --bq_project YOUR_PROJECT
"""

from __future__ import annotations

import argparse
import json
import logging

import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions

from pipelines.common.schema import bq_schema
from pipelines.common.transforms import (
    build_rejected,
    enrich_shipment,
    normalize_shipment,
    parse_csv_line,
    pick_best_duplicate,
    validate_shipment,
)

PIPELINE_NAME = "batch_shipments"
VALID, INVALID = "valid", "invalid"


class ParseNormalizeValidate(beam.DoFn):
    """Parse one CSV line, fix what is safely fixable, and route bad rows to a dead-letter output."""

    def __init__(self):
        self.read_rows = Metrics.counter(PIPELINE_NAME, "rows_read")
        self.valid_rows = Metrics.counter(PIPELINE_NAME, "rows_valid")
        self.invalid_rows = Metrics.counter(PIPELINE_NAME, "rows_rejected")

    def process(self, line: str):
        self.read_rows.inc()
        try:
            raw = parse_csv_line(line)
        except Exception as exc:  # noqa: BLE001 - any parse failure is a dead letter
            self.invalid_rows.inc()
            yield beam.pvalue.TaggedOutput(INVALID, build_rejected(PIPELINE_NAME, line, [f"parse_error: {exc}"]))
            return

        rec, errors = normalize_shipment(raw)
        errors.extend(validate_shipment(rec))
        if errors:
            self.invalid_rows.inc()
            yield beam.pvalue.TaggedOutput(INVALID, build_rejected(PIPELINE_NAME, line, errors))
        else:
            self.valid_rows.inc()
            yield rec


class DedupeByShipmentId(beam.PTransform):
    """Keep one record per shipment_id: the most complete one."""

    def expand(self, pcoll):
        return (
            pcoll
            | "KeyByShipmentId" >> beam.Map(lambda r: (r["shipment_id"], r))
            | "PickBest" >> beam.CombinePerKey(pick_best_duplicate)
            | "DropKey" >> beam.Values()
        )


class CountDuplicates(beam.DoFn):
    def __init__(self):
        self.dupes = Metrics.counter(PIPELINE_NAME, "duplicates_removed")

    def process(self, kv):
        _, n = kv
        if n > 1:
            self.dupes.inc(n - 1)
        yield n


def build_pipeline(p: beam.Pipeline, args) -> dict:
    lines = p | "ReadRawCsv" >> beam.io.ReadFromText(args.input, skip_header_lines=1)
    routed = lines | "ParseNormalizeValidate" >> beam.ParDo(ParseNormalizeValidate()).with_outputs(INVALID, main=VALID)

    valid = routed[VALID]
    _ = (
        valid
        | "KeyForDupCount" >> beam.Map(lambda r: (r["shipment_id"], 1))
        | "CountPerId" >> beam.CombinePerKey(sum)
        | "MeterDuplicates" >> beam.ParDo(CountDuplicates())
    )
    curated = valid | "Dedupe" >> DedupeByShipmentId() | "Enrich" >> beam.Map(enrich_shipment)
    rejected = routed[INVALID]

    if args.output_mode == "local":
        curated | "WriteCuratedJsonl" >> beam.Map(json.dumps) | "CuratedToText" >> beam.io.WriteToText(
            f"{args.output}/curated", file_name_suffix=".jsonl"
        )
        rejected | "WriteRejectedJsonl" >> beam.Map(json.dumps) | "RejectedToText" >> beam.io.WriteToText(
            f"{args.output}/rejected", file_name_suffix=".jsonl"
        )
    else:
        project = args.bq_project
        curated | "WriteStagingBQ" >> beam.io.WriteToBigQuery(
            table=f"{project}:{args.staging_dataset}.{args.staging_table}",
            schema=bq_schema("shipments_curated"),
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            method=beam.io.WriteToBigQuery.Method.FILE_LOADS,
        )
        rejected | "WriteRejectedBQ" >> beam.io.WriteToBigQuery(
            table=f"{project}:{args.quality_dataset}.rejected_records",
            schema=bq_schema("rejected_records"),
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            method=beam.io.WriteToBigQuery.Method.FILE_LOADS,
        )
    return {"curated": curated, "rejected": rejected}


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Local path or gs:// glob of raw CSV files")
    parser.add_argument("--output_mode", choices=["local", "bigquery"], default="local")
    parser.add_argument("--output", default="data/processed/shipments", help="Local output prefix (local mode)")
    parser.add_argument("--bq_project", help="BigQuery project (bigquery mode)")
    parser.add_argument("--staging_dataset", default="logistics_staging")
    parser.add_argument("--staging_table", default="shipments_stg")
    parser.add_argument("--quality_dataset", default="logistics_quality")
    known, pipeline_args = parser.parse_known_args(argv)
    if known.output_mode == "bigquery" and not known.bq_project:
        parser.error("--bq_project is required when --output_mode bigquery")
    return known, pipeline_args


def run(argv=None):
    known, pipeline_args = parse_args(argv)
    options = PipelineOptions(pipeline_args)
    options.view_as(SetupOptions).save_main_session = True
    with beam.Pipeline(options=options) as p:
        build_pipeline(p, known)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
