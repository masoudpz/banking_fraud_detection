# Download Flink Kafka connector JAR for Flink 1.18
$url = "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.18/flink-sql-connector-kafka-3.2.0-1.18.jar"
$out = Join-Path $PSScriptRoot "flink-sql-connector-kafka-3.2.0-1.18.jar"

if (Test-Path $out) {
    Write-Host "Kafka connector already exists: $out"
    exit 0
}

Write-Host "Downloading Flink Kafka connector..."
Invoke-WebRequest -Uri $url -OutFile $out -UseBasicParsing
Write-Host "Downloaded: $out"
