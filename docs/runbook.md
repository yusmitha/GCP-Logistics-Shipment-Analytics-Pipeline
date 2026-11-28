# Operational runbook

Each section: **symptom → check → fix**. Run all `gcloud`/`bq` commands with `--project YOUR_PROJECT`.

## Dataflow job failed
*Alert:* "Dataflow job failed" or Airflow task `run_batch_dataflow` red.

1. Console → Dataflow → job → **Logs** → filter severity `ERROR`. Or:
   `gcloud logging read 'resource.type="dataflow_step" severity>=ERROR' --limit 20 --freshness 2h`
2. Common causes:
   - `403 / permission denied` → the worker SA is missing a role. Compare with `terraform/iam.tf`, then `terraform apply`.
   - `ModuleNotFoundError: pipelines` → job launched without `--setup_file ./setup.py` (direct runs) or with a stale Flex Template image (rebuild).
   - Quota / `ZONE_RESOURCE_POOL_EXHAUSTED` → retry, or set `--worker_zone` to another zone in the region.
3. Fix, then clear the Airflow task. The MERGE makes the re-run safe.

## Data-quality gate failed
*Airflow task:* `check_curated_integrity`, `check_freshness` or `check_rejection_rate`.

1. Rejection rate: run `sql/checks/investigate_rejections.sql` to see which field is failing.
2. If one upstream field broke (e.g. a new date format), either add a safe normalization in `pipelines/common/transforms.py` with a test, or escalate to the source owner.
3. Duplicates in curated → check whether two runs wrote staging concurrently (`max_active_runs=1` should prevent this).
4. Once fixed, re-run from `run_batch_dataflow` for the affected `ds`.

## Streaming backlog
*Alert:* "Shipment events backlog > 5 min".

1. Is the streaming job running? `gcloud dataflow jobs list --status active --region us-central1`
2. If running: check worker CPU and system lag in the job graph. Raise `--max_num_workers` if CPU-bound.
3. If not running (drained to save money): expected. Disable the alert or restart the job.
4. Malformed events don't block the stream: they are in `logistics_quality.rejected_records` with `pipeline = 'streaming_events'`.

## Backfill a date range
```powershell
# Airflow (preferred): reprocesses each day through the same quality gates
airflow dags backfill logistics_shipment_daily -s 2026-11-01 -e 2026-11-07
```
Because staging is truncated per run and curated is MERGEd, backfills never create duplicates.

## Rotate / revoke access
- Remove a human: delete their IAM binding; no keys exist to rotate.
- GitHub deploy compromised: delete the WIF provider (`terraform destroy -target=google_iam_workload_identity_pool_provider.github`).
