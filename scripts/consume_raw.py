#!/usr/bin/env python
"""
Consume and print raw_transactions from Kafka (for testing).

Usage:
    python scripts/consume_raw.py
    python scripts/consume_raw.py --max 10
"""

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from kafka import KafkaConsumer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max", type=int, default=None, help="Max messages to consume")
    parser.add_argument("--bootstrap", type=str, default="127.0.0.1:9092")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        "raw_transactions",
        bootstrap_servers=args.bootstrap,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    count = 0
    for msg in consumer:
        print(json.dumps(msg.value, indent=2))
        count += 1
        if args.max and count >= args.max:
            break

    consumer.close()


if __name__ == "__main__":
    main()
