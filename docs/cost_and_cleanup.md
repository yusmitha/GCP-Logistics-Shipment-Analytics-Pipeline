# Cost control and cleanup

Check current prices on the Google Cloud pricing pages before you start; the guidance below is about **what** bills, not exact amounts.

## Before deploying anything
1. Billing → **Budgets & alerts** → create a budget (e.g. $25) with 50/90/100% email alerts. Or set `billing_account_id` in `terraform.tfvars`.
   Budgets **alert**; they do not stop spending.
2. If your account has free-trial credits, confirm they're active under Billing → Overview.

## What costs money in this project

| Resource | When it bills | How to keep it near zero |
|---|---|---|
| Dataflow **batch** | Only while the job runs (minutes) | `maxWorkers: 2`, `e2-standard-2` (already set) |
| Dataflow **streaming** | **Every minute it is running** | Run for a 15–30 min demo, then drain. `cleanup.ps1` does this. |
| Cloud Composer | **Continuously, even idle** — the biggest risk | Develop with local Airflow (`pip install -r airflow/requirements.txt`, `airflow standalone`). Create Composer only for a screenshot, then delete it the same day. |
| Dataproc Serverless | Per batch run | Batches stop on their own |
| BigQuery | Storage + bytes scanned | 100K rows is tiny; partition filters keep scans small. The free tier covers this project's usage. |
| Cloud Storage | Storage | Lifecycle rules move raw files to Nearline after 30 days and delete temp files after 7 |
| Pub/Sub, Monitoring, Logging | Usage-based | Negligible at this volume |
| Artifact Registry | Image storage | Cleanup policy keeps the last 5 images |

## End of every session
```powershell
.\scripts\cleanup.ps1 -ProjectId YOUR_PROJECT
```

## When the project is finished
Take screenshots first (Dataflow job graphs, BigQuery tables, Airflow DAG run, monitoring alerts, dashboard). Then:
```powershell
.\scripts\cleanup.ps1 -ProjectId YOUR_PROJECT -Destroy
```
Or delete the whole GCP project, which removes everything at once.
