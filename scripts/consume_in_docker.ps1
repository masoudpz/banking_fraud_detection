# Consume enriched_transactions from Kafka via Docker (when host can't reach Kafka)

Set-Location (Join-Path $PSScriptRoot "..")

Write-Host "Consuming enriched_transactions via Docker..." -ForegroundColor Cyan
Write-Host "If Kafka is still starting, the consumer will retry automatically." -ForegroundColor Yellow
docker compose --profile consume run --rm consume-enriched
