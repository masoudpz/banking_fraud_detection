#!/bin/bash
# Start Kafka, Zookeeper, and Flink via Docker Compose
# Requires: Docker

cd "$(dirname "$0")/.."

# Download Flink Kafka connector if needed
CONNECTOR_JAR="flink_jobs/lib/flink-sql-connector-kafka-3.2.0-1.18.jar"
if [ ! -f "$CONNECTOR_JAR" ]; then
    echo "Downloading Flink Kafka connector..."
    ./flink_jobs/lib/download_connector.sh
fi

echo "Starting Kafka and Zookeeper..."
docker-compose up -d

echo "Waiting for services to be ready..."
sleep 20

echo "Services running:"
echo "  Kafka: localhost:9092"
echo "  (PyFlink runs locally - no Docker Flink needed)"
echo "To stop: docker-compose down"
