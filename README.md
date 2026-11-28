# GCP Logistics & Shipment Analytics Pipeline

End-to-end data engineering pipeline for shipment tracking and delivery performance on Google Cloud:
**batch + streaming ingestion → Apache Beam/Dataflow → BigQuery warehouse → data-quality gates → Airflow orchestration → Power BI**,
provisioned with **Terraform** and tested in **GitHub Actions**.

> Synthetic data only. This is an independent portfolio project, not affiliated with any carrier, and contains no real customer data.

```mermaid
flowchart LR
    subgraph Sources
        CSV[Daily shipment CSV<br/>100K rows + injected defects]
        EVT[Tracking events<br/>JSON simulator]
    end
    CSV --> GCS[(Cloud Storage<br/>raw bucket)]
    EVT --> PS[[Pub/Sub<br/>shipment-events]]
    GCS --> DFB[Dataflow batch<br/>Beam: parse · normalize · validate · dedupe · enrich]
    PS --> DFS[Dataflow streaming<br/>Beam: validate · 1-min event-time windows]
    DFB --> STG[(BQ staging)]
    STG -- MERGE --> CUR[(BQ curated<br/>partitioned + clustered)]
    DFS --> CUR
    DFB -. rejects .-> DLQ[(BQ quality.rejected_records)]
    DFS -. rejects .-> DLQ
    CUR --> DIM[(BQ analytics<br/>star schema · KPI views · MV)]
    CUR --> SPK[Dataproc Serverless<br/>PySpark route metrics]
    SPK --> DIM
    DIM --> PBI[Power BI dashboard]
    AF{{Airflow / Composer}} -. orchestrates .-> DFB & STG & SPK
    MON{{Cloud Monitoring<br/>alerts · log metrics · budget}} -. watches .-> DFB & DFS & PS
```

## What's in the repo

| Area | Path | Highlights |
|---|---|---|
| Synthetic data | `scripts/generate_shipments.py` | 100K shipments across 25 US cities, realistic distances, seasonality, carrier-specific delay rates. Injects duplicates, missing values, invalid dates and format inconsistencies, and writes a **manifest** of exactly what was injected. |
| Batch pipeline | `pipelines/batch/` | Beam: parse → normalize → validate → **dead-letter** → de-dup by `shipment_id` → enrich (transit/delay days, on-time flag). Beam metrics counters. Local or BigQuery sink. Flex Template (`Dockerfile`, `metadata.json`). |
| Streaming pipeline | `pipelines/streaming/` | Pub/Sub → Beam with **event-time** from a message attribute, 1-minute fixed windows, late data up to 5 min, dead-letter output. |
| Event simulator | `scripts/publish_events.py` | Ordered tracking events per shipment; ~2% malformed, ~3% late. Dry-run mode needs no GCP. |
| Spark | `pipelines/spark/route_performance.py` | Route performance (p90 transit, cost/kg) and monthly carrier scorecard with window ranking. Runs on Dataproc Serverless or locally. |
| Warehouse | `sql/` | Partitioned/clustered DDL, idempotent **MERGE** (upsert/backfill-safe), star schema, KPI views with window functions, materialized view, cost evidence queries, SLI checks. |
| Data quality | `data_quality/` | **Great Expectations** suite (17 expectations) + custom checks + source-to-target **reconciliation** against the manifest. |
| Orchestration | `airflow/dags/logistics_shipment_daily.py` | Sensor → Flex Template → MERGE → quality gates → star schema → Dataproc → archive. Retries, backoff, failure callback feeding a log-based alert. |
| IaC | `terraform/` | APIs, buckets with lifecycle rules, Artifact Registry, BigQuery datasets/tables (schemas shared with the pipeline code), Pub/Sub, least-privilege service accounts, Workload Identity Federation for GitHub, alert policies, budget. |
| CI/CD | `.github/workflows/ci.yml` | Ruff, pytest, 10K-row smoke run, DAG import check, `terraform fmt/validate`, optional keyless Flex Template deploy. |
| Docs | `docs/` | Architecture decisions, day-by-day build guide, runbook, cost & cleanup, resume/interview notes. Power BI guide in `dashboards/`. |

## Results from a local run (100,000 shipments)

All numbers below come from running this code on the DirectRunner (`results/`). They will match your run when you use `--seed 42`.

| Metric | Value |
|---|---|
| Raw rows ingested | 101,500 (100,000 shipments + 1,500 injected duplicates) |
| Format defects auto-fixed (casing, units, `$`, US dates, whitespace) | 3,033 |
| Rows rejected to dead-letter | 1,960 — **exactly** the number of fatal defects injected |
| Duplicates removed | 1,500 — exactly the number injected |
| Curated unique shipments | 98,040 |
| Great Expectations suite | 17/17 passed |
| Unit + integration tests | 37 passed locally (+ Spark test needing Java 17, + Airflow DAG test in CI) |
| On-time delivery rate | 87.6% (Carrier A 92.6% → Carrier D 82.5%) |
| Average transit time | 2.78 days |
| Top delay reason | Weather (4,098 shipments) |

## Results on Google Cloud (deployed run, November 2026)

The same code was deployed to a GCP project and produced identical numbers to the local run.

| Component | Result |
|---|---|
| Terraform | 72 resources provisioned: buckets with lifecycle rules, BigQuery datasets/tables, Pub/Sub, least-privilege service accounts, Artifact Registry, alert policies |
| Dataflow batch | 101,500 raw rows → **98,040 curated + 1,960 dead-letter**, matching the local run exactly |
| BigQuery | Idempotent MERGE (re-run affected **0 rows**), star schema (1 fact + 5 dimensions), 5 KPI views, materialized view |
| Materialized view | Carrier KPI query scanned **19 KB** instead of the full table |
| Pub/Sub + streaming Dataflow | 2,100 events published → **2,070 loaded in real time**; malformed events routed to the dead-letter table |
| Dataproc Serverless (PySpark) | Route performance and monthly carrier scorecard written back to BigQuery |
| Cloud Monitoring | Alerts on Dataflow job failure, Pub/Sub backlog > 5 min, and Airflow task failure |

### Screenshots

**Dataflow batch job**
![Dataflow batch job graph](docs/images/dataflow_batch_graph.png)

**Cloud results reconcile with the local run (98,040 curated / 1,960 rejected)**
![BigQuery reconciliation](docs/images/bigquery_reconciliation.png)

**Carrier on-time rate from the materialized view**
![Carrier KPIs](docs/images/bigquery_carrier_kpis.png)

**Real-time tracking events loaded by the streaming pipeline**
![Streaming events](docs/images/streaming_events.png)

**Dataproc Serverless (PySpark): 10 worst-performing routes**
![Spark route performance](docs/images/spark_route_performance.png)

**Cloud Monitoring alert policies**
![Monitoring alerts](docs/images/monitoring_alerts.png)

## Quick start (local, free, ~5 minutes)

Windows PowerShell, Python 3.11 or 3.12:

```powershell
git clone https://github.com/yusmitha/GCP-Logistics-Shipment-Analytics-Pipeline.git
cd GCP-Logistics-Shipment-Analytics-Pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest
.\scripts\run_local_demo.ps1
```

PySpark tests need Java 17; they are skipped if it's missing.

## Deploy to Google Cloud

Follow `docs/build_guide.md` day by day. Short version:

```powershell
gcloud auth login
gcloud auth application-default login
gcloud config set project YOUR_PROJECT

cd terraform
copy terraform.tfvars.example terraform.tfvars   # then edit it
terraform init
terraform apply
cd ..

bq query --use_legacy_sql=false --project_id YOUR_PROJECT "$(Get-Content sql/04_kpi_views.sql -Raw)"
.\scripts\upload_raw.ps1 -ProjectId YOUR_PROJECT
.\scripts\build_flex_template.ps1 -ProjectId YOUR_PROJECT
# then trigger the Airflow DAG, or run the pipeline directly (see the docstring in each pipeline file)
```

**Before you deploy, read `docs/cost_and_cleanup.md`.** Streaming Dataflow jobs and Cloud Composer environments bill continuously until stopped. Run `.\scripts\cleanup.ps1 -ProjectId YOUR_PROJECT` at the end of every session.

## Repository layout

```
airflow/dags/            Airflow DAG (Composer-compatible)
dashboards/              Power BI build guide and DAX measures
data/raw, data/processed Generated locally, git-ignored
data_quality/            Great Expectations suite, custom checks, CLI runner
docs/                    Architecture, build guide, runbook, cost, resume notes
pipelines/
  common/                Shared schema + pure-Python transforms (unit-tested)
  schemas/               BigQuery JSON schemas (used by Beam AND Terraform)
  batch/                 Beam batch pipeline + Flex Template metadata
  streaming/             Beam streaming pipeline
  spark/                 PySpark job for Dataproc
results/                 Data-quality report and KPI summary from the last local run
scripts/                 Data generator, event publisher, PowerShell helpers
sql/                     DDL, MERGE, star schema, views, MV, checks
terraform/               Infrastructure as code
tests/                   pytest suite
```

## License

MIT
