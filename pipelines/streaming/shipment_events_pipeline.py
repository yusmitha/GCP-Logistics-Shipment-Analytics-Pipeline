"""Streaming pipeline: Pub/Sub shipment tracking events -> BigQuery.

Flow
    ReadFromPubSub(timestamp_attribute=event_timestamp)
        -> ParseValidateEvent --valid--> WriteToBigQuery(curated.shipment_events)
                          |            \\-> 1-minute fixed windows -> counts per event_type -> curated.event_counts_1min
                          \\-invalid-> quality.rejected_records

Run on Dataflow:
    python -m pipelines.streaming.shipment_events_pipeline ^
        --runner DataflowRunner --streaming --project YOUR_PROJECT --region us-central1 ^
        --temp_location gs://YOUR_PROJECT-dataflow/temp --setup_file ./setup.py ^
        --service_account_email dataflow-runner@YOUR_PROJECT.iam.gserviceaccount.com ^
        --max_num_workers 2 ^
        --subscription projects/YOUR_PROJECT/subscriptions/shipment-events-dataflow ^
        --bq_project YOUR_PROJECT

Streaming jobs run (and bill) until you drain or cancel them — see docs/cost_and_cleanup.md.
"""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
from apache_beam.transforms import trigger, window

from pipelines.common.schema import bq_schema
from pipelines.common.transforms import build_rejected, clean_event, parse_event, validate_event

PIPELINE_NAME = "streaming_events"
VALID, INVALID = "valid", "invalid"
WINDOW_SECONDS = 60
ALLOWED_LATENESS_SECONDS = 300


class ParseValidateEvent(beam.DoFn):
    def __init__(self):
        self.ok = Metrics.counter(PIPELINE_NAME, "events_valid")
        self.bad = Metrics.counter(PIPELINE_NAME, "events_rejected")

    def process(self, payload):
        raw = payload.decode("utf-8", errors="replace") if isinstance(payload, bytes) else payload
        try:
            evt = parse_event(raw)
        except Exception as exc:  # noqa: BLE001
            self.bad.inc()
            yield beam.pvalue.TaggedOutput(INVALID, build_rejected(PIPELINE_NAME, raw, [f"parse_error: {exc}"]))
            return
        errors = validate_event(evt)
        if errors:
            self.bad.inc()
            yield beam.pvalue.TaggedOutput(INVALID, build_rejected(PIPELINE_NAME, raw, errors))
            return
        self.ok.inc()
        yield clean_event(evt)


class FormatWindowCount(beam.DoFn):
    def process(self, kv, win=beam.DoFn.WindowParam):
        event_type, count = kv
        yield {
            "window_start": datetime.fromtimestamp(float(win.start), tz=timezone.utc).isoformat(),
            "window_end": datetime.fromtimestamp(float(win.end), tz=timezone.utc).isoformat(),
            "event_type": event_type,
            "event_count": count,
        }


class CountEventsPerWindow(beam.PTransform):
    """Event-time tumbling windows with late-data handling.

    Fires once when the watermark passes the end of the window, then again for
    each late element (up to ALLOWED_LATENESS_SECONDS). Late firings are
    DISCARDING, so each output row is a delta — sum rows per window downstream.
    """

    def expand(self, events):
        return (
            events
            | "Window1Min" >> beam.WindowInto(
                window.FixedWindows(WINDOW_SECONDS),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.DISCARDING,
                allowed_lateness=ALLOWED_LATENESS_SECONDS,
            )
            | "KeyByType" >> beam.Map(lambda e: (e["event_type"], 1))
            | "CountPerType" >> beam.CombinePerKey(sum)
            | "FormatRow" >> beam.ParDo(FormatWindowCount())
        )


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscription", required=True, help="projects/<p>/subscriptions/<s>")
    parser.add_argument("--bq_project", required=True)
    parser.add_argument("--curated_dataset", default="logistics_curated")
    parser.add_argument("--quality_dataset", default="logistics_quality")
    return parser.parse_known_args(argv)


def run(argv=None):
    known, pipeline_args = parse_args(argv)
    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True
    options.view_as(SetupOptions).save_main_session = True
    proj = known.bq_project

    with beam.Pipeline(options=options) as p:
        routed = (
            p
            | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=known.subscription, timestamp_attribute="event_timestamp")
            | "ParseValidate" >> beam.ParDo(ParseValidateEvent()).with_outputs(INVALID, main=VALID)
        )
        events = routed[VALID]

        events | "WriteEvents" >> beam.io.WriteToBigQuery(
            table=f"{proj}:{known.curated_dataset}.shipment_events",
            schema=bq_schema("shipment_events"),
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            insert_retry_strategy="RETRY_ON_TRANSIENT_ERROR",
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        )
        events | "CountPerWindow" >> CountEventsPerWindow() | "WriteCounts" >> beam.io.WriteToBigQuery(
            table=f"{proj}:{known.curated_dataset}.event_counts_1min",
            schema=bq_schema("event_counts_1min"),
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            insert_retry_strategy="RETRY_ON_TRANSIENT_ERROR",
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        )
        routed[INVALID] | "WriteRejected" >> beam.io.WriteToBigQuery(
            table=f"{proj}:{known.quality_dataset}.rejected_records",
            schema=bq_schema("rejected_records"),
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            insert_retry_strategy="RETRY_ON_TRANSIENT_ERROR",
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
