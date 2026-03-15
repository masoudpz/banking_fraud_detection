# Run Flink enrichment job in Docker (when host can't reach Kafka)
# Requires: Kafka running, replay done, connector JAR in flink_jobs/lib/

Set-Location (Join-Path $PSScriptRoot "..")

$connectorJar = "flink_jobs\lib\flink-sql-connector-kafka-3.2.0-1.18.jar"
if (-not (Test-Path $connectorJar)) {
    Write-Host "Downloading Kafka connector..." -ForegroundColor Yellow
    & "flink_jobs\lib\download_connector.ps1"
}

Write-Host "Running Flink enrichment in Docker (connects to kafka:29092)..." -ForegroundColor Cyan
Write-Host "First run may take a few minutes to build the image." -ForegroundColor Yellow
Write-Host "Press Ctrl+C to stop" -ForegroundColor Gray
docker compose --profile flink run --build --rm flink-enrichment
