# Build the batch pipeline's Flex Template image and register the template spec in GCS.
#   .\scripts\build_flex_template.ps1 -ProjectId my-project
param(
    [Parameter(Mandatory = $true)][string]$ProjectId,
    [string]$Region = "us-central1",
    [string]$Tag = "latest"
)
$ErrorActionPreference = "Stop"
$image = "$Region-docker.pkg.dev/$ProjectId/dataflow/shipments-batch:$Tag"

Write-Host "Building $image with Cloud Build (takes ~5 min)..." -ForegroundColor Cyan
gcloud builds submit --project $ProjectId --tag $image .

Write-Host "Registering template spec..." -ForegroundColor Cyan
gcloud dataflow flex-template build "gs://$ProjectId-dataflow/templates/shipments_batch.json" `
    --project $ProjectId --image $image --sdk-language PYTHON --metadata-file pipelines/batch/metadata.json

gcloud storage cp pipelines/spark/route_performance.py "gs://$ProjectId-dataflow/spark/route_performance.py"
Write-Host "Done. Template: gs://$ProjectId-dataflow/templates/shipments_batch.json" -ForegroundColor Green
