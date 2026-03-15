#!/usr/bin/env python
"""Run the Phase 5 backtesting and retraining workflow."""

from __future__ import annotations

import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from spark_pipeline.backtesting import run_backtesting
from spark_pipeline.common import build_spark_session


def main() -> None:
    spark = build_spark_session(app_name="FraudDetectionBacktesting")
    try:
        results = run_backtesting(spark)
        print("Backtesting complete.")
        print(json.dumps(results, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
