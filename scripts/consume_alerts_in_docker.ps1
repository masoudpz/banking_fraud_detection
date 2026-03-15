# Consume fraud_alerts via Docker (Phase 4)

Set-Location (Join-Path $PSScriptRoot "..")

Write-Host "Consuming fraud_alerts via Docker..." -ForegroundColor Cyan
docker compose --profile alerts run --rm consume-alerts
