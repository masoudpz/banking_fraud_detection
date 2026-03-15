# Run Flink enrichment job (PyFlink - runs locally, connects to Kafka)
# Prerequisites: Kafka running, connector JAR downloaded, data replayed

Set-Location (Join-Path $PSScriptRoot "..")

# Use project .env Python (has pyflink)
$pythonExe = Join-Path $PSScriptRoot "..\\.env\Scripts\python.exe"
if (-not (Test-Path $pythonExe)) {
    $pythonExe = Join-Path $PSScriptRoot "..\\.env\python.exe"
}
if (-not (Test-Path $pythonExe)) {
    $pythonExe = "python"
}

# Download connector if needed
$connectorJar = "flink_jobs\lib\flink-sql-connector-kafka-3.2.0-1.18.jar"
if (-not (Test-Path $connectorJar)) {
    Write-Host "Downloading Kafka connector..."
    & "flink_jobs\lib\download_connector.ps1"
}

Write-Host "Starting Flink enrichment job (PyFlink)..." -ForegroundColor Cyan
& $pythonExe flink_jobs/enrichment_job.py
