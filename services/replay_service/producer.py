"""
Transaction replay producer.

Reads PaySim CSV, maps rows to TransactionEvent schema, and publishes to Kafka.
Supports replay speed control and partial replay for testing.
"""

import json
import logging
import os
import sys
import time
import uuid
from pathlib import Path

# Add project root to path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError:
    raise ImportError("Install kafka-python: pip install kafka-python")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# PaySim CSV column mapping
PAYSIM_COLUMNS = {
    "step": "step",
    "type": "type",
    "amount": "amount",
    "nameOrig": "nameOrig",
    "oldbalanceOrg": "oldbalanceOrg",
    "newbalanceOrig": "newbalanceOrig",
    "nameDest": "nameDest",
    "oldbalanceDest": "oldbalanceDest",
    "newbalanceDest": "newbalanceDest",
    "isFraud": "isFraud",
    "isFlaggedFraud": "isFlaggedFraud",
}


def row_to_event(row: dict, row_index: int) -> dict:
    """Map a PaySim CSV row to TransactionEvent schema."""
    return {
        "transaction_id": str(uuid.uuid4()),
        "event_time": int(row["step"]),
        "transaction_type": str(row["type"]).upper(),
        "amount": float(row["amount"]),
        "source_account": str(row.get("nameOrig", "")),
        "dest_account": str(row.get("nameDest", "")),
        "source_balance_before": float(row["oldbalanceOrg"]),
        "source_balance_after": float(row["newbalanceOrig"]),
        "dest_balance_before": float(row["oldbalanceDest"]),
        "dest_balance_after": float(row["newbalanceDest"]),
        "is_fraud": bool(int(row["isFraud"])),
        "is_flagged_fraud": bool(int(row.get("isFlaggedFraud", 0))),
    }


def load_config():
    """Load configuration from env and defaults."""
    import yaml

    config_path = PROJECT_ROOT / "configs" / "app" / "defaults.yaml"
    config = {}
    if config_path.exists():
        with open(config_path) as f:
            config = yaml.safe_load(f) or {}

    return {
        "kafka_bootstrap": os.getenv("KAFKA_BOOTSTRAP_SERVERS", config.get("kafka", {}).get("bootstrap_servers", "localhost:9092")),
        "topic": os.getenv("KAFKA_RAW_TOPIC", config.get("kafka", {}).get("raw_transactions_topic", "raw_transactions")),
        "speed_multiplier": int(os.getenv("REPLAY_SPEED", config.get("replay", {}).get("speed_multiplier", 60))),
        "max_rows": os.getenv("REPLAY_MAX_ROWS") and int(os.getenv("REPLAY_MAX_ROWS")) or config.get("replay", {}).get("max_rows"),
        "batch_size": int(os.getenv("REPLAY_BATCH_SIZE", config.get("replay", {}).get("batch_size", 100))),
        "data_path": os.getenv("PAYSIM_DATA_PATH", config.get("data", {}).get("paysim_path", "data/raw/PS_20174392719_1491204439457_log.csv")),
        "sample_path": os.getenv("PAYSIM_SAMPLE_PATH", config.get("data", {}).get("sample_path", "data/samples/sample_transactions.csv")),
    }


def get_data_path(config: dict) -> Path:
    """Resolve data path - use sample if main file doesn't exist."""
    path = Path(config["data_path"])
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    if path.exists():
        return path
    # Fallback to sample
    sample = Path(config["sample_path"])
    if not sample.is_absolute():
        sample = PROJECT_ROOT / sample
    if sample.exists():
        logger.info("Using sample data: %s", sample)
        return sample
    raise FileNotFoundError(
        f"PaySim data not found at {path} or {sample}. "
        "Download from Kaggle or run scripts/generate_sample_data.py"
    )


def run_replay(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "raw_transactions",
    data_path: str | Path = None,
    speed_multiplier: int = 60,
    max_rows: int | None = None,
    batch_size: int = 100,
):
    """
    Run the transaction replay.

    Args:
        bootstrap_servers: Kafka broker address
        topic: Target topic name
        data_path: Path to PaySim CSV
        speed_multiplier: 1 step = 1/speed_multiplier seconds. 60 = 1 step/sec.
        max_rows: Max rows to replay (None = all)
        batch_size: Producer batch size
    """
    import csv

    config = load_config()
    data_path = data_path or get_data_path(config)
    bootstrap_servers = bootstrap_servers or config["kafka_bootstrap"]
    topic = topic or config["topic"]
    speed_multiplier = speed_multiplier or config["speed_multiplier"]
    max_rows = max_rows if max_rows is not None else config["max_rows"]
    batch_size = batch_size or config["batch_size"]

    logger.info(
        "Starting replay: %s -> %s (speed=%s, max_rows=%s)",
        data_path,
        topic,
        speed_multiplier,
        max_rows,
    )

    # Retry producer creation (Kafka may still be starting)
    producer = None
    for attempt in range(1, 6):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                batch_size=batch_size,
                linger_ms=10,
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=30000,
            )
            break
        except KafkaError as e:
            if attempt < 5:
                logger.warning("Kafka connect attempt %d/5 failed: %s. Retrying in 10s...", attempt, e)
                time.sleep(10)
            else:
                logger.error("Could not connect to Kafka after 5 attempts. Is Kafka running? docker-compose up -d")
                raise

    last_step = None
    sent = 0
    errors = 0

    try:
        with open(data_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for i, row in enumerate(reader):
                if max_rows is not None and i >= max_rows:
                    break

                try:
                    event = row_to_event(row, i)
                    key = event["transaction_id"]
                    producer.send(topic, value=event, key=key)

                    # Replay timing: step is in simulated hours
                    step = event["event_time"]
                    if last_step is not None and step > last_step:
                        delay = (step - last_step) / speed_multiplier
                        if delay > 0:
                            time.sleep(delay)
                    last_step = step

                    sent += 1
                    if sent % 1000 == 0:
                        logger.info("Sent %d events", sent)

                except Exception as e:
                    errors += 1
                    logger.warning("Row %d error: %s", i, e)

        producer.flush()
        logger.info("Replay complete. Sent=%d, Errors=%d", sent, errors)

    except KafkaError as e:
        logger.error("Kafka error: %s", e)
        raise
    finally:
        producer.close()


def main():
    """CLI entry point."""
    config = load_config()
    data_path = get_data_path(config)

    run_replay(
        bootstrap_servers=config["kafka_bootstrap"],
        topic=config["topic"],
        data_path=data_path,
        speed_multiplier=config["speed_multiplier"],
        max_rows=config["max_rows"],
        batch_size=config["batch_size"],
    )


if __name__ == "__main__":
    main()
