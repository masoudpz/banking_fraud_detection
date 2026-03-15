#!/usr/bin/env python
"""Run the Phase 3 Spark batch training pipeline."""

from __future__ import annotations

import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from spark_pipeline.common import build_spark_session
from spark_pipeline.training import train_models


def main() -> None:
    spark = build_spark_session()
    try:
        results = train_models(spark)
        print("Training complete.")
        print(json.dumps(results, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
