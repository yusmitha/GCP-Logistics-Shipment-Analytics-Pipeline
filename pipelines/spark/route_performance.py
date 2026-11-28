"""PySpark job: route- and carrier-level performance metrics from curated shipments.

Runs on Dataproc Serverless (reads/writes BigQuery through the bundled
spark-bigquery connector) or locally against the JSONL output of the batch
pipeline.

Local:
    python -m pipelines.spark.route_performance --input_format jsonl ^
        --input "data/processed/shipments/curated-*.jsonl" --output_format parquet --output results/spark

Dataproc Serverless:
    gcloud dataproc batches submit pyspark pipelines/spark/route_performance.py ^
        --region us-central1 --version 2.2 --service-account dataflow-runner@YOUR_PROJECT.iam.gserviceaccount.com ^
        --deps-bucket gs://YOUR_PROJECT-dataflow ^
        -- --input_format bigquery --input YOUR_PROJECT.logistics_curated.shipments ^
           --output_format bigquery --output YOUR_PROJECT.logistics_analytics ^
           --temp_bucket YOUR_PROJECT-dataflow
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def route_metrics(df: DataFrame, min_shipments: int = 20) -> DataFrame:
    delivered = df.filter(F.col("shipment_status") == "Delivered")
    return (
        delivered.groupBy("origin_city", "destination_city", "route", "service_type")
        .agg(
            F.count("*").alias("delivered_shipments"),
            F.round(F.avg(F.col("is_on_time").cast("int")), 4).alias("on_time_rate"),
            F.round(F.avg("transit_days"), 2).alias("avg_transit_days"),
            F.percentile_approx("transit_days", 0.9).alias("p90_transit_days"),
            F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
            F.round(F.sum("shipping_cost") / F.sum("package_weight_kg"), 2).alias("cost_per_kg"),
            F.round(F.avg("distance_miles"), 0).cast("int").alias("avg_distance_miles"),
        )
        .filter(F.col("delivered_shipments") >= min_shipments)  # suppress noisy, tiny routes
    )


def carrier_monthly_scorecard(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("month", F.trunc(F.col("shipment_date").cast("date"), "month"))
        .groupBy("month", "carrier")
        .agg(
            F.count("*").alias("shipments"),
            F.sum(F.when(F.col("shipment_status") == "Delivered", 1).otherwise(0)).alias("delivered"),
            F.round(F.avg(F.col("is_on_time").cast("int")), 4).alias("on_time_rate"),
            F.sum(F.col("is_delayed").cast("int")).alias("delayed_shipments"),
            F.sum(F.when(F.col("shipment_status") == "Exception", 1).otherwise(0)).alias("exceptions"),
            F.round(F.sum("shipping_cost"), 2).alias("revenue"),
        )
        .withColumn(
            "on_time_rank",
            F.dense_rank().over(Window.partitionBy("month").orderBy(F.desc("on_time_rate"))),
        )
    )


def read_input(spark: SparkSession, fmt: str, path: str) -> DataFrame:
    if fmt == "bigquery":
        return spark.read.format("bigquery").option("table", path).load()
    if fmt == "jsonl":
        return spark.read.json(path)
    return spark.read.parquet(path)


def write_output(df: DataFrame, fmt: str, target: str, name: str, temp_bucket: str | None) -> None:
    if fmt == "bigquery":
        (
            df.write.format("bigquery")
            .option("table", f"{target}.{name}")
            .option("temporaryGcsBucket", temp_bucket)
            .mode("overwrite")
            .save()
        )
    else:
        df.coalesce(1).write.mode("overwrite").parquet(f"{target}/{name}")


def main(argv=None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--input_format", choices=["bigquery", "jsonl", "parquet"], default="bigquery")
    p.add_argument("--output", required=True, help="BigQuery project.dataset, or a local/GCS directory")
    p.add_argument("--output_format", choices=["bigquery", "parquet"], default="bigquery")
    p.add_argument("--temp_bucket", help="GCS bucket for the BigQuery connector (bigquery output)")
    args = p.parse_args(argv)

    spark = SparkSession.builder.appName("logistics-route-performance").getOrCreate()
    df = read_input(spark, args.input_format, args.input).cache()
    write_output(route_metrics(df), args.output_format, args.output, "route_performance", args.temp_bucket)
    write_output(carrier_monthly_scorecard(df), args.output_format, args.output, "carrier_monthly_scorecard", args.temp_bucket)
    spark.stop()


if __name__ == "__main__":
    main()
