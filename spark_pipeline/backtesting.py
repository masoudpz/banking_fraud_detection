"""Rolling-window backtesting and retraining workflow for Phase 5."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_pipeline.common import ensure_dir, load_config, resolve_paysim_path
from spark_pipeline.features import build_training_frame, load_transactions
from spark_pipeline.training import add_weight_column, compute_class_weight, train_model_suite


def _build_windows(df: DataFrame, config: dict) -> list[dict]:
    backtesting = config.get("backtesting", {})
    num_windows = int(backtesting.get("num_windows", 3))
    min_train_ratio = float(backtesting.get("min_train_ratio", 0.5))
    validation_ratio = float(backtesting.get("validation_ratio", 0.15))
    test_ratio = float(backtesting.get("test_ratio", 0.15))
    step_ratio = float(backtesting.get("step_ratio", 0.1))

    windows = []
    for index in range(num_windows):
        train_ratio = min_train_ratio + index * step_ratio
        val_ratio = train_ratio + validation_ratio
        test_end_ratio = val_ratio + test_ratio
        if test_end_ratio >= 0.999:
            break

        train_end, val_end, test_end = df.approxQuantile(
            "event_time", [train_ratio, val_ratio, test_end_ratio], 0.01
        )
        windows.append(
            {
                "window_index": index + 1,
                "train_ratio": train_ratio,
                "validation_ratio": val_ratio,
                "test_end_ratio": test_end_ratio,
                "train_end": train_end,
                "validation_end": val_end,
                "test_end": test_end,
            }
        )
    return windows


def _slice_window(df: DataFrame, window: dict) -> tuple[DataFrame, DataFrame, DataFrame]:
    train_df = df.filter(F.col("event_time") <= F.lit(window["train_end"]))
    val_df = df.filter(
        (F.col("event_time") > F.lit(window["train_end"]))
        & (F.col("event_time") <= F.lit(window["validation_end"]))
    )
    test_df = df.filter(
        (F.col("event_time") > F.lit(window["validation_end"]))
        & (F.col("event_time") <= F.lit(window["test_end"]))
    )
    return train_df, val_df, test_df


def run_backtesting(spark) -> dict:
    """Run rolling-window backtests and write versioned retraining outputs."""
    config = load_config()
    data_path = resolve_paysim_path(config)
    frame = build_training_frame(load_transactions(spark, str(data_path)))

    retraining_dir = ensure_dir(
        config.get("backtesting", {}).get(
            "retraining_dir", "spark_pipeline/artifacts/retraining"
        )
    )
    report_path = Path(
        config.get("backtesting", {}).get(
            "report_path", "monitoring/reports/backtesting_metrics.json"
        )
    )
    if not report_path.is_absolute():
        report_path = Path(__file__).resolve().parents[1] / report_path
    report_path.parent.mkdir(parents=True, exist_ok=True)

    windows = _build_windows(frame, config)
    backtest_results = {
        "data_path": str(data_path),
        "num_rows": frame.count(),
        "windows": [],
    }

    best_versions = []

    for window in windows:
        train_df, val_df, test_df = _slice_window(frame, window)
        positive_weight = compute_class_weight(train_df)
        train_df = add_weight_column(train_df, positive_weight)
        val_df = add_weight_column(val_df, positive_weight)
        test_df = add_weight_column(test_df, positive_weight)

        window_dir = retraining_dir / f"window_{window['window_index']:02d}"
        model_results, best_model = train_model_suite(train_df, val_df, test_df, window_dir)

        window_result = {
            "window_index": window["window_index"],
            "time_bounds": {
                "train_end": window["train_end"],
                "validation_end": window["validation_end"],
                "test_end": window["test_end"],
            },
            "split_sizes": {
                "train_rows": train_df.count(),
                "validation_rows": val_df.count(),
                "test_rows": test_df.count(),
            },
            "best_model": best_model,
            "models": model_results,
            "artifact_dir": str(window_dir),
        }
        backtest_results["windows"].append(window_result)

        best_versions.append(
            {
                "window_index": window["window_index"],
                "best_model": best_model,
                "artifact_path": model_results[best_model]["artifact_path"]
                if best_model
                else None,
            }
        )

    manifest_path = retraining_dir / "retraining_manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as file_obj:
        json.dump(best_versions, file_obj, indent=2)

    backtest_results["manifest_path"] = str(manifest_path)
    with open(report_path, "w", encoding="utf-8") as file_obj:
        json.dump(backtest_results, file_obj, indent=2)
    backtest_results["report_path"] = str(report_path)
    return backtest_results
