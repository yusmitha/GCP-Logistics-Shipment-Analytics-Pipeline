# Architecture & design decisions

## Data flow

1. **Landing.** A daily CSV lands in `gs://<project>-raw/shipments/ingest_date=YYYY-MM-DD/`. Hive-style partitioned paths make backfills trivial (re-run a date and you re-read only that folder).
2. **Batch transform (Dataflow).** `ParseNormalizeValidate` separates three outcomes for every row:
   - *fixable* inconsistencies (status casing, `4.5kg`, `$24.99`, `01/10/2026`, stray whitespace) are normalized;
   - *fatal* defects (missing keys, impossible dates, negative weight, unknown status, date order violations) go to a **dead-letter** table with the raw line and every error message;
   - valid rows are **de-duplicated** on `shipment_id` (keep the most complete record) and **enriched** with `transit_days`, `delay_days`, `is_delayed`, `is_on_time`, `route`.
3. **Staging → curated.** Dataflow writes `logistics_staging.shipments_stg` (WRITE_TRUNCATE). A BigQuery `MERGE` upserts into `logistics_curated.shipments`, so status changes (In Transit → Delivered) update the existing row and a re-run is idempotent.
4. **Streaming.** Tracking events arrive on Pub/Sub. The pipeline uses the `event_timestamp` attribute as event time, writes every valid event to `shipment_events`, and aggregates 1-minute windows into `event_counts_1min`.
5. **Quality gates.** Airflow runs `sql/checks/*.sql` with `BigQueryCheckOperator`; a failed check stops downstream tasks so bad data never reaches the dashboard.
6. **Marts.** The star schema (`sql/03`) and KPI views (`sql/04`) serve Power BI; Dataproc Serverless writes route and carrier metrics to `logistics_analytics`.

## Key decisions and trade-offs

| Decision | Why | Trade-off / alternative |
|---|---|---|
| Staging table + MERGE instead of direct append | Idempotent re-runs, handles late status updates (a simple CDC pattern) | Extra DML cost; for very large tables, MERGE on a partition-bounded source |
| Partition `shipments` by `shipment_date`, cluster by region/service/carrier/status | Dashboard queries filter on date ranges and group by these columns | Partition by ingestion time would be simpler but wouldn't prune business-date queries |
| Dead-letter table instead of failing the job | One bad row shouldn't block 100K good ones; rejects are queryable for root-cause analysis | Need an alert on rejection *rate* (`check_rejection_rate.sql`) so silent data loss can't happen |
| Dedupe keeps the most complete record | Upstream re-sends sometimes drop optional fields | Last-write-wins needs a reliable source timestamp, which this source lacks |
| Event time from a Pub/Sub attribute | Correct windows even when events arrive late or out of order | Requires publishers to set the attribute (RFC 3339) |
| `DISCARDING` late firings | Each output row is a delta; consumers `SUM` per window | `ACCUMULATING` gives final totals per row but needs upsert semantics downstream |
| Streaming inserts for the stream | Simple, works with dict rows from Python | Storage Write API is cheaper at scale and supports exactly-once; worth migrating for production volumes |
| Dataproc **Serverless** for Spark | No cluster to forget to delete; pay per batch | Slower start-up than a warm cluster |
| Flex Template for the batch job | Versioned image, parameterized launches from Airflow/CI | Image build adds a few minutes to deploys |
| Shared JSON schemas (`pipelines/schemas`) | Beam, Terraform and tests use one definition, so schema drift shows up as a failing test | Schema changes need a coordinated deploy (add nullable columns first) |
| Local Airflow instead of Composer for development | Composer bills continuously, even idle | Deploying the same DAG to Composer is a copy into its `dags/` bucket |

## Schema evolution

- Adding a column: add it as `NULLABLE` in the JSON schema, update `enrich_shipment`, run `terraform apply` (BigQuery allows additive changes in place), then deploy the pipeline.
- Changing a type or dropping a column: create a new table version (`shipments_v2`), backfill with `INSERT ... SELECT`, swap views, then retire the old table.

## Security

- Workers run as `dataflow-runner`, not the default Compute Engine service account. Its roles are scoped to specific buckets, datasets and the subscription.
- Power BI uses a separate read-only `powerbi-reader` account.
- GitHub Actions authenticates through Workload Identity Federation, so no service-account keys are stored anywhere.
- Buckets enforce uniform bucket-level access and public access prevention.
- Extensions to discuss in interviews: CMEK on datasets, VPC Service Controls around BigQuery/GCS, Secret Manager for any API credentials, DLP inspection if real PII (names, addresses) were added.
