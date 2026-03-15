# Consume model_scores via Docker (Phase 4)

Set-Location (Join-Path $PSScriptRoot "..")

Write-Host "Consuming model_scores via Docker..." -ForegroundColor Cyan
docker compose --profile scores run --rm consume-scores
