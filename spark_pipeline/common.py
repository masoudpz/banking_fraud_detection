"""Shared helpers for the Spark batch pipeline."""

from __future__ import annotations

import os
from pathlib import Path

import yaml
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_config() -> dict:
    """Load project defaults from the app config."""
    config_path = PROJECT_ROOT / "configs" / "app" / "defaults.yaml"
    if not config_path.exists():
        return {}
    with open(config_path, encoding="utf-8") as file_obj:
        return yaml.safe_load(file_obj) or {}


def resolve_paysim_path(config: dict) -> Path:
    """Resolve the PaySim CSV path, falling back to the sample dataset."""
    data_config = config.get("data", {})
    primary = Path(os.getenv("PAYSIM_DATA_PATH", data_config.get("paysim_path", "")))
    sample = Path(os.getenv("PAYSIM_SAMPLE_PATH", data_config.get("sample_path", "")))

    if primary and not primary.is_absolute():
        primary = PROJECT_ROOT / primary
    if sample and not sample.is_absolute():
        sample = PROJECT_ROOT / sample

    if primary.exists():
        return primary
    if sample.exists():
        return sample
    raise FileNotFoundError(
        f"PaySim dataset not found at {primary} or sample path {sample}."
    )


def ensure_dir(path_str: str) -> Path:
    """Create a directory if needed and return its resolved path."""
    path = Path(path_str)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    path.mkdir(parents=True, exist_ok=True)
    return path


def build_spark_session(app_name: str | None = None) -> SparkSession:
    """Create a local Spark session for batch training."""
    config = load_config()
    spark_config = config.get("spark", {})
    spark = (
        SparkSession.builder.appName(
            app_name or spark_config.get("app_name", "FraudDetectionTraining")
        )
        .master(os.getenv("SPARK_MASTER", spark_config.get("master", "local[*]")))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
