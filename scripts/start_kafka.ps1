# Start Kafka, Zookeeper, and Flink via Docker Compose
# Requires: Docker Desktop

Set-Location (Join-Path $PSScriptRoot "..")

# Download Flink Kafka connector if needed
$connectorJar = "flink_jobs\lib\flink-sql-connector-kafka-3.2.0-1.18.jar"
if (-not (Test-Path $connectorJar)) {
    Write-Host "Downloading Flink Kafka connector..." -ForegroundColor Yellow
    & "flink_jobs\lib\download_connector.ps1"
}

Write-Host "Starting Kafka and Zookeeper..." -ForegroundColor Cyan
docker-compose up -d

Write-Host "Waiting for services to be ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 20

Write-Host "Services running:" -ForegroundColor Green
Write-Host "  Kafka: localhost:9092"
Write-Host "  (PyFlink runs locally - no Docker Flink needed)"
Write-Host "To stop: docker-compose down" -ForegroundColor Gray
