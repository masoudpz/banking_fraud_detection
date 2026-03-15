#!/bin/bash
# Download Flink Kafka connector JAR for Flink 1.18
URL="https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.18/flink-sql-connector-kafka-3.2.0-1.18.jar"
OUT="$(dirname "$0")/flink-sql-connector-kafka-3.2.0-1.18.jar"

if [ -f "$OUT" ]; then
    echo "Kafka connector already exists: $OUT"
    exit 0
fi

echo "Downloading Flink Kafka connector..."
curl -L -o "$OUT" "$URL"
echo "Downloaded: $OUT"
