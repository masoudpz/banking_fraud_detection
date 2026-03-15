# Run replay via docker-compose (same network as Kafka)
# Use when host can't reach Kafka (e.g. Docker Desktop on Windows)

Set-Location (Join-Path $PSScriptRoot "..")

Write-Host "Running replay via docker-compose (connects to kafka:29092)..." -ForegroundColor Cyan
docker compose run --rm replay
