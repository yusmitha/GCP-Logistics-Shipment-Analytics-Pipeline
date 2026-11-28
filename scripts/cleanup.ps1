# Stop everything that can bill you. Run at the end of every working session.
#   .\scripts\cleanup.ps1 -ProjectId my-project            # stop running jobs only
#   .\scripts\cleanup.ps1 -ProjectId my-project -Destroy   # also delete all Terraform resources
param(
    [Parameter(Mandatory = $true)][string]$ProjectId,
    [string]$Region = "us-central1",
    [switch]$Destroy
)
$ErrorActionPreference = "Continue"

Write-Host "Draining active Dataflow jobs (streaming jobs bill until stopped)..." -ForegroundColor Cyan
$jobs = gcloud dataflow jobs list --project $ProjectId --region $Region --status active --format "value(JOB_ID)"
foreach ($job in $jobs) {
    if ($job) { gcloud dataflow jobs drain $job --project $ProjectId --region $Region }
}

Write-Host "Checking for Dataproc clusters (batches stop on their own)..." -ForegroundColor Cyan
gcloud dataproc clusters list --project $ProjectId --region $Region

if ($Destroy) {
    Write-Host "Destroying Terraform-managed resources..." -ForegroundColor Yellow
    Push-Location terraform
    terraform destroy -auto-approve
    Pop-Location
}
Write-Host "Cleanup finished. Check Billing > Reports tomorrow to confirm spend is flat." -ForegroundColor Green
