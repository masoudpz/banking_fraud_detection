"""
Flink streaming job: Transaction enrichment with append-only features.

Consumes raw_transactions from Kafka, computes per-transaction derived features
using event time metadata, and emits append-only records to enriched_transactions.

Run: python flink_jobs/enrichment_job.py

Requires: Kafka running, flink-sql-connector-kafka JAR in flink_jobs/lib/
Use the project .env:  .\.env\Scripts\Activate.ps1  then  python flink_jobs/enrichment_job.py
"""

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

# Kafka bootstrap - use localhost when running PyFlink locally (Kafka in Docker)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw_transactions")
ENRICHED_TOPIC = os.getenv("KAFKA_ENRICHED_TOPIC", "enriched_transactions")

# Path to Kafka connector JAR
CONNECTOR_JAR = PROJECT_ROOT / "flink_jobs" / "lib" / "flink-sql-connector-kafka-3.2.0-1.18.jar"


def main():
    try:
        from pyflink.table import EnvironmentSettings, TableEnvironment
    except ImportError:
        print("Error: apache-flink not found. Activate the project env and install:")
        print("  .\\.env\\Scripts\\Activate.ps1")
        print("  pip install apache-flink==1.18.1")
        sys.exit(1)

    if not CONNECTOR_JAR.exists():
        print(f"Error: Kafka connector JAR not found at {CONNECTOR_JAR}")
        print("Run: .\\flink_jobs\\lib\\download_connector.ps1  (or download_connector.sh)")
        sys.exit(1)

    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Add Kafka connector JAR (use forward slashes for file URL)
    jar_path = "file:///" + str(CONNECTOR_JAR).replace("\\", "/")
    t_env.get_config().set("pipeline.jars", jar_path)

    # Create raw transactions source table.
    # event_time (step) is converted to rowtime: 1 step = 1 hour.
    t_env.execute_sql(f"""
        CREATE TABLE raw_transactions (
            transaction_id STRING,
            event_time BIGINT,
            transaction_type STRING,
            amount DOUBLE,
            source_account STRING,
            dest_account STRING,
            source_balance_before DOUBLE,
            source_balance_after DOUBLE,
            dest_balance_before DOUBLE,
            dest_balance_after DOUBLE,
            is_fraud BOOLEAN,
            is_flagged_fraud BOOLEAN,
            rowtime AS TIMESTAMPADD(HOUR, event_time, TIMESTAMP '1970-01-01 00:00:00'),
            WATERMARK FOR rowtime AS rowtime - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{RAW_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id' = 'flink-enrichment',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'ISO-8601'
        )
    """)

    t_env.execute_sql("""
        CREATE TEMPORARY VIEW enriched_view AS
        SELECT
            transaction_id,
            event_time,
            transaction_type,
            amount,
            source_account,
            dest_account,
            source_balance_before,
            source_balance_after,
            dest_balance_before,
            dest_balance_after,
            is_fraud,
            is_flagged_fraud,
            CAST(source_balance_before - source_balance_after AS DOUBLE) AS source_balance_delta,
            CAST(dest_balance_after - dest_balance_before AS DOUBLE) AS dest_balance_delta,
            CASE
                WHEN source_balance_before > 0
                THEN amount / source_balance_before
                ELSE 1.0
            END AS amount_to_source_balance_ratio,
            CAST(source_balance_after = 0 AS BOOLEAN) AS source_drained_flag,
            CAST(transaction_type IN ('TRANSFER', 'CASH_OUT') AS BOOLEAN) AS is_transfer_or_cashout
        FROM raw_transactions
    """)

    # Create sink table as append-only Kafka JSON.
    t_env.execute_sql(f"""
        CREATE TABLE enriched_transactions (
            transaction_id STRING,
            event_time BIGINT,
            transaction_type STRING,
            amount DOUBLE,
            source_account STRING,
            dest_account STRING,
            source_balance_before DOUBLE,
            source_balance_after DOUBLE,
            dest_balance_before DOUBLE,
            dest_balance_after DOUBLE,
            is_fraud BOOLEAN,
            is_flagged_fraud BOOLEAN,
            source_balance_delta DOUBLE,
            dest_balance_delta DOUBLE,
            amount_to_source_balance_ratio DOUBLE,
            source_drained_flag BOOLEAN,
            is_transfer_or_cashout BOOLEAN
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{ENRICHED_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'ISO-8601'
        )
    """)

    # Execute insert
    print("Starting Flink enrichment job...")
    print(f"  Source: {RAW_TOPIC}")
    print(f"  Sink: {ENRICHED_TOPIC}")
    print(f"  Kafka: {KAFKA_BOOTSTRAP}")
    result = t_env.execute_sql(
        "INSERT INTO enriched_transactions SELECT * FROM enriched_view"
    )
    # Keep the process alive for the lifetime of the streaming job.
    result.wait()


if __name__ == "__main__":
    main()
