#!/usr/bin/env python
"""Consume and print model_scores from Kafka."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max", type=int, default=None, help="Max messages to consume")
    parser.add_argument(
        "--bootstrap",
        type=str,
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
    )
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()

    consumer = None
    for attempt in range(1, 6):
        try:
            consumer = KafkaConsumer(
                "model_scores",
                bootstrap_servers=args.bootstrap,
                auto_offset_reset="earliest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=args.timeout * 1000,
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=30000,
            )
            break
        except NoBrokersAvailable:
            if attempt == 5:
                print("Could not connect to Kafka after 5 attempts.")
                sys.exit(1)
            print(f"Kafka not ready yet ({attempt}/5). Retrying in 10 seconds...")
            time.sleep(10)

    print(f"Waiting for messages from model_scores (timeout {args.timeout}s)...")
    count = 0
    for msg in consumer:
        print(json.dumps(msg.value, indent=2))
        count += 1
        if args.max and count >= args.max:
            break
    consumer.close()


if __name__ == "__main__":
    main()
