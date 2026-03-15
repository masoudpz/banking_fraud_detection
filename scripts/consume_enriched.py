#!/usr/bin/env python
"""
Consume and print enriched_transactions from Kafka (for testing Phase 2).

Usage:
    python scripts/consume_enriched.py
    python scripts/consume_enriched.py --max 10
"""

import argparse
import json
import os
import sys
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max", type=int, default=None, help="Max messages to consume")
    parser.add_argument("--bootstrap", type=str, default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--timeout", type=int, default=30, help="Seconds to wait for first message")
    args = parser.parse_args()

    consumer = None
    for attempt in range(1, 6):
        try:
            consumer = KafkaConsumer(
                "enriched_transactions",
                bootstrap_servers=args.bootstrap,
                auto_offset_reset="earliest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
                consumer_timeout_ms=args.timeout * 1000,
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=30000,
            )
            break
        except NoBrokersAvailable:
            if attempt < 5:
                print(
                    f"Kafka not ready yet ({attempt}/5). Retrying in 10 seconds..."
                )
                time.sleep(10)
            else:
                print("Could not connect to Kafka after 5 attempts.")
                sys.exit(1)

    print(f"Waiting for messages from enriched_transactions (timeout {args.timeout}s)...")
    count = 0
    for msg in consumer:
        if msg.value is not None:
            print(json.dumps(msg.value, indent=2))
            count += 1
            if args.max and count >= args.max:
                break

    consumer.close()
    if count == 0:
        print("\nNo messages received. Check:")
        print("  1. Flink job is running: python flink_jobs/enrichment_job.py")
        print("  2. Replay data first: python scripts/replay_data.py --max-rows 1000 --speed 3600")
        print("  3. Wait 30-60 seconds for watermarks/windows to emit")
        print("  4. Run replay WHILE Flink is running (replay in one terminal, Flink in another)")
        sys.exit(1)


if __name__ == "__main__":
    main()
