# Upload today's raw CSV to the landing path the Airflow DAG waits for.
#   .\scripts\upload_raw.ps1 -ProjectId my-project [-IngestDate 2026-11-28]
param(
    [Parameter(Mandatory = $true)][string]$ProjectId,
    [string]$IngestDate = (Get-Date -Format "yyyy-MM-dd"),
    [string]$File = "data/raw/shipments.csv"
)
$ErrorActionPreference = "Stop"
$dest = "gs://$ProjectId-raw/shipments/ingest_date=$IngestDate/shipments.csv"
gcloud storage cp $File $dest
gcloud storage cp ($File -replace '\.csv$', '.manifest.json') ($dest -replace '\.csv$', '.manifest.json')
Write-Host "Uploaded to $dest" -ForegroundColor Green
