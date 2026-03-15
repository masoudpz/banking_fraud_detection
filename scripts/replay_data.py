#!/usr/bin/env python
"""
Replay PaySim transactions to Kafka.

Usage:
    python scripts/replay_data.py                    # Use config defaults
    python scripts/replay_data.py --max-rows 1000    # Replay first 1000 rows
    python scripts/replay_data.py --speed 1          # Real-time (1 step = 1 hour)
    python scripts/replay_data.py --speed 3600       # Fast: 1 step per second

Environment variables:
    KAFKA_BOOTSTRAP_SERVERS  Default: localhost:9092
    REPLAY_SPEED              Speed multiplier (default: 60)
    REPLAY_MAX_ROWS           Max rows to replay (default: all)
    PAYSIM_DATA_PATH          Path to PaySim CSV
"""

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from services.replay_service.producer import load_config, run_replay, get_data_path


def main():
    parser = argparse.ArgumentParser(description="Replay PaySim transactions to Kafka")
    parser.add_argument("--max-rows", type=int, default=None, help="Max rows to replay")
    parser.add_argument("--speed", type=int, default=None, help="Speed multiplier (1 step = 1/speed seconds)")
    parser.add_argument("--data-path", type=str, default=None, help="Path to PaySim CSV")
    parser.add_argument("--bootstrap", type=str, default=None, help="Kafka bootstrap servers")
    args = parser.parse_args()

    config = load_config()
    data_path = args.data_path or get_data_path(config)

    run_replay(
        bootstrap_servers=args.bootstrap or config["kafka_bootstrap"],
        topic=config["topic"],
        data_path=data_path,
        speed_multiplier=args.speed or config["speed_multiplier"],
        max_rows=args.max_rows or config["max_rows"],
        batch_size=config["batch_size"],
    )


if __name__ == "__main__":
    main()
