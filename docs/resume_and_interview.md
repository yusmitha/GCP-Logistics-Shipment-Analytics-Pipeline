# Resume update and interview prep

**Rule:** a bullet goes on the resume only after you have run that part yourself. Keep the screenshot or log that proves it. Interviewers for a Data Engineer III role will ask you to walk through any line.

## Resume: project section

### Version A — use now (code complete, run locally)
**GCP Logistics & Shipment Analytics Pipeline** | Python, Apache Beam, SQL, Great Expectations, PySpark, Terraform, Airflow, GitHub Actions
- Built an Apache Beam pipeline that cleanses, validates and de-duplicates 100K+ synthetic shipment records, routing invalid rows to a dead-letter output; reconciliation matched all 1,960 injected defects and 1,500 duplicates exactly.
- Designed a BigQuery warehouse model with date partitioning, clustering, an idempotent MERGE for incremental loads, a star schema and KPI views for on-time rate, transit time and delay root causes.
- Implemented 17 Great Expectations checks plus source-to-target reconciliation, covered by a 38-test pytest suite run in GitHub Actions CI.
- Authored Terraform for GCS, BigQuery, Pub/Sub, least-privilege service accounts and Cloud Monitoring alerts, plus an Airflow DAG with quality gates *(in progress: cloud deployment)*.

### Version B — after you deploy on GCP (edit the numbers to match your run)
**GCP Logistics & Shipment Analytics Pipeline** | GCP (Dataflow, BigQuery, Pub/Sub, Dataproc, Cloud Storage), Apache Beam, Airflow, Terraform
- Built batch and streaming pipelines on Dataflow (Apache Beam, Python) ingesting shipment files from Cloud Storage and tracking events from Pub/Sub into BigQuery, with event-time windowing, late-data handling and dead-letter routing.
- Modeled a partitioned and clustered BigQuery warehouse with an idempotent MERGE for upserts and backfills; partition pruning cut scanned bytes by __% on date-filtered dashboard queries.
- Orchestrated the daily workflow in Airflow (Flex Template launch → MERGE → quality gates → star schema → Dataproc Serverless PySpark), blocking downstream loads when data-quality SLIs fail.
- Provisioned all infrastructure with Terraform, including least-privilege service accounts, Workload Identity Federation for keyless GitHub Actions deploys, GCS lifecycle policies, and Cloud Monitoring alerts on job failures and Pub/Sub backlog.
- Delivered a Power BI dashboard on the star schema tracking on-time delivery, transit times, exceptions and carrier performance.

## Other resume edits
- **Summary**, second-to-last sentence: "Google Cloud Platform (GCP), BigQuery, and modern cloud data engineering architectures." has no verb. After deploying, change it to: *"Hands-on with GCP (BigQuery, Dataflow/Apache Beam, Pub/Sub, Dataproc) through an end-to-end logistics data platform."*
- **Technical skills**: after deploying, move GCP from "Cloud Platform Exposure" into "Cloud & Data Platforms". Add *Apache Beam, Dataflow, Pub/Sub, Dataproc, Terraform, Great Expectations, PySpark* only for what you ran.
- The job asks for streaming/CDC and IaC. Lead the project bullets with those, since they're the gaps your work history doesn't already cover.

## Job requirement → where to point in this repo

| FedEx Data Engineer III requirement | Evidence |
|---|---|
| Batch & streaming on Dataflow, Pub/Sub, GCS, Dataproc | `pipelines/batch`, `pipelines/streaming`, `pipelines/spark` |
| BigQuery schemas, partitioning/clustering, performant SQL, materialized views | `sql/01`, `sql/04`, `sql/05`, `sql/06` |
| Ingestion patterns, CDC, schema evolution, backfills | `sql/02` MERGE, `docs/architecture.md` (schema evolution), `docs/runbook.md` (backfill) |
| Testable code, unit/integration tests, schema versioning | `tests/`, shared `pipelines/schemas/*.json` |
| Observability: logs, metrics, alerts, data SLIs | Beam counters, `terraform/monitoring.tf`, `sql/checks/` |
| Data quality (Great Expectations), runbooks, incident response | `data_quality/`, `docs/runbook.md` |
| IAM, service accounts, Workload Identity, Secret Manager/KMS | `terraform/iam.tf`; KMS/DLP as discussion points in `docs/architecture.md` |
| CI/CD, templated Dataflow deploys, Airflow DAGs, Terraform | `.github/workflows/ci.yml`, `Dockerfile` + `metadata.json`, `airflow/dags` |
| Cost: query tuning, Parquet/Avro, GCS lifecycle, slot sizing | `sql/06`, `terraform/main.tf` lifecycle rules, `docs/cost_and_cleanup.md` |

**Not covered (be upfront):** Java/Scala, Datastream/Kafka CDC, VPC Service Controls. Good answer: *"I used a MERGE-based upsert to handle re-sent records. With Datastream I'd land change streams in GCS/BigQuery and apply the same MERGE keyed on the primary key and source commit timestamp."*

## Questions to practise (answer out loud using this repo)
1. Walk me through what happens to one malformed CSV row from landing to dashboard.
2. Why MERGE into curated instead of appending? What happens if yesterday's job is re-run?
3. How did you choose the partition and cluster columns? How would you prove they help?
4. Event time vs processing time: what happens to an event that arrives 3 minutes late? 10 minutes late?
5. How do you know no rows were lost? (Reconciliation: raw = curated + rejected + duplicates.)
6. A quality gate fails at 6 a.m. What do you do? (Runbook.)
7. Why a dedicated service account, and why Workload Identity Federation instead of a key?
8. What would change at 1 billion rows/day? (Storage Write API, Avro/Parquet landing, BigQuery reservations, autoscaling limits, partition-bounded MERGE.)
9. How do you add a column without downtime?
10. What does this cost to run, and how did you keep it low?
