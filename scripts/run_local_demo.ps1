# Runs the whole pipeline on your laptop — no Google Cloud account or cost.
# From the repo root, with the venv active:   .\scripts\run_local_demo.ps1
$ErrorActionPreference = "Stop"

Write-Host "1/5  Generating 100,000 synthetic shipments (+ injected defects)..." -ForegroundColor Cyan
python scripts/generate_shipments.py --rows 100000 --seed 42 --out data/raw/shipments.csv

Write-Host "2/5  Running the Apache Beam batch pipeline (DirectRunner)..." -ForegroundColor Cyan
if (Test-Path data/processed/shipments) { Remove-Item -Recurse -Force data/processed/shipments }
python -m pipelines.batch.shipments_batch_pipeline --input data/raw/shipments.csv `
    --output_mode local --output data/processed/shipments --runner DirectRunner

Write-Host "3/5  Data quality checks + Great Expectations..." -ForegroundColor Cyan
python -m data_quality.run_quality --raw data/raw/shipments.csv `
    --processed data/processed/shipments --report results/data_quality_report.json
if ($LASTEXITCODE -ne 0) { throw "Data quality checks failed - see results/data_quality_report.json" }

Write-Host "4/5  KPI summary..." -ForegroundColor Cyan
python scripts/local_kpis.py --processed data/processed/shipments --out results

Write-Host "5/5  Sample streaming events (dry run)..." -ForegroundColor Cyan
python scripts/publish_events.py --shipments 200 --dry-run data/raw/events_sample.jsonl

Write-Host "Done. Outputs are in data/processed/ and results/." -ForegroundColor Green
