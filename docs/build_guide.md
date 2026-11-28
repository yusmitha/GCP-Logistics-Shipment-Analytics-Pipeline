# Day-by-day build guide (Windows + VS Code)

The code is complete. Work through it a day at a time: read the files for that day, run them, break something on purpose, and commit with a meaningful message. The goal is that you can explain every line in an interview.

**One change from the original plan:** infrastructure is created with Terraform from Day 3 instead of by hand, then "Day 11" adds CI/CD and keyless deploys. Creating resources by hand and then again in Terraform causes conflicts.

---

### Day 1 — Repo and environment
- Create the GitHub repo, clone it, copy these files in, `python -m venv .venv`, `.\.venv\Scripts\Activate.ps1`, `pip install -r requirements-dev.txt`.
- Install the Google Cloud CLI and Terraform (`winget install Hashicorp.Terraform`). Optional: Java 17 for the PySpark tests (`winget install EclipseAdoptium.Temurin.17.JDK`).
- Run `pytest`. Commit: `chore: project scaffold`.

### Day 2 — Synthetic data
- Read `scripts/generate_shipments.py`. Run it and open the CSV and the `.manifest.json`.
- Find examples of each defect type in the CSV (search for `kg`, `$`, `2026-02-30`, `Lost??`).
- Interview point: *why generate a manifest?* So the pipeline's output can be reconciled to the exact number of injected problems.

### Day 3 — GCP project, budget, Terraform, Cloud Storage
```powershell
gcloud auth login
gcloud auth application-default login
gcloud config set project YOUR_PROJECT
cd terraform; copy terraform.tfvars.example terraform.tfvars   # edit project_id, alert_email
terraform init; terraform plan; terraform apply
cd ..; .\scripts\upload_raw.ps1 -ProjectId YOUR_PROJECT
```
- Check in the console: buckets with lifecycle rules, datasets, tables (open `shipments` → Details shows partitioning and clustering).

### Day 4 — BigQuery SQL
- Load the local output to BigQuery so you can practise SQL before Dataflow exists:
  ```powershell
  python -m pipelines.batch.shipments_batch_pipeline --input data/raw/shipments.csv --output_mode local --output data/processed/shipments
  bq load --source_format=NEWLINE_DELIMITED_JSON logistics_staging.shipments_stg "data/processed/shipments/curated-00000-of-00001.jsonl" pipelines/schemas/shipments_curated.json
  ```
- Run `sql/02` (MERGE), then `sql/03`, `sql/04`, `sql/05` in the BigQuery console.
- Run `sql/06` part A and compare **bytes processed** for the two queries. Screenshot it for `docs/`.

### Day 5 — Apache Beam locally
- Read `pipelines/common/transforms.py`, then `pipelines/batch/shipments_batch_pipeline.py`.
- Run `.\scripts\run_local_demo.ps1`. Open `data/processed/shipments/rejected-*.jsonl` and read some errors.
- Add a new rule (e.g. reject `distance_miles < 10`), write a failing test first, then make it pass.

### Day 6 — Dataflow batch
- Run the batch pipeline on Dataflow directly (command in the pipeline's docstring), with `--output_mode bigquery`.
- Watch the job graph; find the `rows_rejected` and `duplicates_removed` counters under **Job metrics → Custom counters**.
- Then build the Flex Template: `.\scripts\build_flex_template.ps1 -ProjectId YOUR_PROJECT`.

### Day 7 — Pub/Sub and streaming
- Start the streaming job (command in `pipelines/streaming/shipment_events_pipeline.py`).
- In a second terminal: `python scripts/publish_events.py --project YOUR_PROJECT --shipments 300 --rate 30`.
- Query `shipment_events`, `event_counts_1min` and the streaming rows in `rejected_records`.
- **Drain the job when done:** `.\scripts\cleanup.ps1 -ProjectId YOUR_PROJECT`.

### Day 8 — PySpark and Dataproc
- Locally: `python -m pipelines.spark.route_performance --input_format jsonl --input "data/processed/shipments/curated-*.jsonl" --output_format parquet --output results/spark`
- On GCP: the `gcloud dataproc batches submit` command in the file's docstring. Query `logistics_analytics.route_performance`.

### Day 9 — Data quality and tests
- Read `data_quality/ge_suite.py` and `checks.py`; run `python -m data_quality.run_quality ...` and open the report.
- Make a check fail on purpose (e.g. raise `--fatal-rate` to 0.2 and see the rejection-rate logic), then restore it.
- `pytest -v` and read the test names. They document what the pipeline guarantees.

### Day 10 — Airflow
- Airflow does not run natively on Windows. Use **WSL2 (Ubuntu)**: `pip install -r airflow/requirements.txt`, then `airflow standalone`, with `AIRFLOW__CORE__DAGS_FOLDER` pointing to `airflow/dags`.
- Set the env vars listed in the DAG docstring. Add a `google_cloud_default` connection (Admin → Connections), using your application-default credentials.
- Trigger the DAG for the date you uploaded. Screenshot the graph view after a green run.
- Cloud Composer is optional and expensive. If you try it, delete the environment the same day.

### Day 11 — CI/CD
- Push to GitHub and watch Actions run the lint, tests, DAG check and Terraform validation.
- Optional keyless deploy: set `github_repository` in tfvars, `terraform apply`, then add repo **variables** `GCP_PROJECT_ID`, `GCP_WIF_PROVIDER`, `GCP_DEPLOYER_SA` (from `terraform output`). Run the workflow manually with *deploy* checked.

### Day 12 — Monitoring, logging, security
- Cloud Monitoring → Alerting: confirm the three policies exist. Trigger one: publish events with the streaming job stopped and wait for the backlog alert.
- Review `terraform/iam.tf` and be ready to explain why each role is there.

### Day 13 — Power BI
- Follow `dashboards/powerbi_guide.md`.

### Day 14 — Documentation and resume
- Replace the Results table in the README with your cloud run numbers and add screenshots to `docs/images/`.
- Update your resume using `docs/resume_and_interview.md`. List only what you actually ran.
- Run `.\scripts\cleanup.ps1 -ProjectId YOUR_PROJECT -Destroy` once screenshots are saved.
