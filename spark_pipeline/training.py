"""Train and evaluate offline fraud detection models with PySpark."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from random_forest_utils import parse_random_forest_debug_string
from spark_pipeline.common import ensure_dir, load_config, resolve_paysim_path
from spark_pipeline.features import build_training_frame, load_transactions, time_based_split

NUMERIC_FEATURES = [
    "event_time",
    "amount",
    "source_balance_before",
    "source_balance_after",
    "dest_balance_before",
    "dest_balance_after",
    "is_flagged_fraud",
    "source_balance_delta",
    "dest_balance_delta",
    "amount_to_source_balance_ratio",
    "amount_to_dest_balance_ratio",
    "source_drained_flag",
    "is_transfer_or_cashout",
    "balance_mismatch_flag",
]


def compute_class_weight(df: DataFrame) -> float:
    """Return negative/positive ratio for imbalance handling."""
    counts = {
        row["label"]: row["count"]
        for row in df.groupBy("label").count().collect()
    }
    positives = max(counts.get(1.0, 0), 1)
    negatives = max(counts.get(0.0, 0), 1)
    return negatives / positives


def add_weight_column(df: DataFrame, positive_weight: float) -> DataFrame:
    """Add class weight column used by the classifiers."""
    return df.withColumn(
        "class_weight",
        F.when(F.col("label") == 1.0, F.lit(float(positive_weight))).otherwise(
            F.lit(1.0)
        ),
    )


def build_feature_stages():
    """Create the shared feature transformation stages."""
    type_indexer = StringIndexer(
        inputCol="transaction_type",
        outputCol="transaction_type_index",
        handleInvalid="keep",
        stringOrderType="alphabetAsc",
    )
    type_encoder = OneHotEncoder(
        inputCols=["transaction_type_index"],
        outputCols=["transaction_type_encoded"],
    )
    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ["transaction_type_encoded"],
        outputCol="features",
        handleInvalid="keep",
    )
    return [type_indexer, type_encoder, assembler]


def get_model_specs() -> dict:
    """Return the baseline model estimators used across offline workflows."""
    return {
        "logistic_regression": LogisticRegression(
            labelCol="label",
            featuresCol="features",
            weightCol="class_weight",
            maxIter=50,
            regParam=0.01,
        ),
        "random_forest": RandomForestClassifier(
            labelCol="label",
            featuresCol="features",
            weightCol="class_weight",
            numTrees=80,
            maxDepth=8,
            seed=42,
        ),
    }


def evaluate_predictions(predictions: DataFrame) -> dict:
    """Compute binary classification metrics and confusion matrix counts."""
    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR",
    )
    pr_auc = evaluator.evaluate(predictions)

    stats_row = predictions.select(
        F.sum(
            F.when((F.col("label") == 1.0) & (F.col("prediction") == 1.0), 1).otherwise(0)
        ).alias("tp"),
        F.sum(
            F.when((F.col("label") == 0.0) & (F.col("prediction") == 1.0), 1).otherwise(0)
        ).alias("fp"),
        F.sum(
            F.when((F.col("label") == 0.0) & (F.col("prediction") == 0.0), 1).otherwise(0)
        ).alias("tn"),
        F.sum(
            F.when((F.col("label") == 1.0) & (F.col("prediction") == 0.0), 1).otherwise(0)
        ).alias("fn"),
    ).collect()[0]

    tp = int(stats_row["tp"] or 0)
    fp = int(stats_row["fp"] or 0)
    tn = int(stats_row["tn"] or 0)
    fn = int(stats_row["fn"] or 0)

    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if (precision + recall)
        else 0.0
    )

    return {
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "pr_auc": pr_auc,
        "confusion_matrix": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        "fraud_capture_rate": recall,
    }


def _vector_to_list(vector) -> list[float]:
    """Convert a Spark vector-like object to a Python list."""
    if hasattr(vector, "toArray"):
        return [float(value) for value in vector.toArray().tolist()]
    return [float(value) for value in list(vector)]


def export_model_artifact(fitted_pipeline, model_name: str, model_dir: Path) -> Path:
    """Persist lightweight model artifacts using plain files instead of Spark save()."""
    model_dir.mkdir(parents=True, exist_ok=True)
    final_stage = fitted_pipeline.stages[-1]
    indexer_stage = fitted_pipeline.stages[0]
    encoder_stage = fitted_pipeline.stages[1]
    transaction_type_labels = [str(label) for label in getattr(indexer_stage, "labels", [])]
    encoded_type_labels = list(transaction_type_labels)
    if indexer_stage.getHandleInvalid() == "keep":
        encoded_type_labels.append("INVALID")
    retained_type_labels = (
        encoded_type_labels[:-1] if encoder_stage.getDropLast() else encoded_type_labels
    )
    stream_feature_order = NUMERIC_FEATURES + [
        f"transaction_type__{label}" for label in retained_type_labels
    ]

    artifact = {
        "model_name": model_name,
        "estimator_class": final_stage.__class__.__name__,
        "pipeline_stages": [stage.__class__.__name__ for stage in fitted_pipeline.stages],
        "numeric_features": NUMERIC_FEATURES,
        "categorical_feature": "transaction_type",
        "transaction_type_labels": transaction_type_labels,
        "one_hot_drop_last": bool(encoder_stage.getDropLast()),
        "stream_feature_order": stream_feature_order,
    }

    if model_name == "logistic_regression":
        artifact["parameters"] = {
            "coefficients": _vector_to_list(final_stage.coefficients),
            "intercept": float(final_stage.intercept),
            "num_features": int(final_stage.numFeatures),
        }
    elif model_name == "random_forest":
        debug_string = final_stage.toDebugString
        artifact["parameters"] = {
            "num_trees": int(final_stage.getNumTrees),
            "trees": parse_random_forest_debug_string(debug_string),
            "feature_importances": _vector_to_list(final_stage.featureImportances),
            "tree_weights": [float(weight) for weight in final_stage.treeWeights],
            "total_num_nodes": int(final_stage.totalNumNodes),
        }
        debug_path = model_dir / "trees.txt"
        with open(debug_path, "w", encoding="utf-8") as file_obj:
            file_obj.write(debug_string)
        artifact["trees_debug_path"] = str(debug_path)

    artifact_path = model_dir / "model_artifact.json"
    with open(artifact_path, "w", encoding="utf-8") as file_obj:
        json.dump(artifact, file_obj, indent=2)
    return artifact_path


def train_model_suite(
    train_df: DataFrame,
    val_df: DataFrame,
    test_df: DataFrame,
    artifacts_dir: Path,
) -> tuple[dict, str | None]:
    """Train the baseline model suite and return metrics plus the best model name."""
    feature_stages = build_feature_stages()
    model_specs = get_model_specs()

    model_results = {}
    best_model_name = None
    best_f1 = -1.0

    for model_name, estimator in model_specs.items():
        pipeline = Pipeline(stages=feature_stages + [estimator])
        fitted = pipeline.fit(train_df)

        val_predictions = fitted.transform(val_df)
        test_predictions = fitted.transform(test_df)
        val_metrics = evaluate_predictions(val_predictions)
        test_metrics = evaluate_predictions(test_predictions)

        model_dir = artifacts_dir / model_name
        artifact_path = export_model_artifact(fitted, model_name, model_dir)

        model_results[model_name] = {
            "validation": val_metrics,
            "test": test_metrics,
            "artifact_path": str(artifact_path),
        }

        if val_metrics["f1"] > best_f1:
            best_f1 = val_metrics["f1"]
            best_model_name = model_name

    return model_results, best_model_name


def train_models(spark) -> dict:
    """Train baseline models and return metrics plus artifact locations."""
    config = load_config()
    data_path = resolve_paysim_path(config)
    training_frame = build_training_frame(load_transactions(spark, str(data_path)))
    train_df, val_df, test_df = time_based_split(training_frame)

    positive_weight = compute_class_weight(train_df)
    train_df = add_weight_column(train_df, positive_weight)
    val_df = add_weight_column(val_df, positive_weight)
    test_df = add_weight_column(test_df, positive_weight)

    artifacts_dir = ensure_dir(config.get("spark", {}).get("artifacts_dir", "spark_pipeline/artifacts"))
    reports_dir = ensure_dir(config.get("spark", {}).get("reports_dir", "monitoring/reports"))

    results = {
        "data_path": str(data_path),
        "splits": {
            "train_rows": train_df.count(),
            "validation_rows": val_df.count(),
            "test_rows": test_df.count(),
        },
        "models": {},
    }

    model_results, best_model_name = train_model_suite(
        train_df, val_df, test_df, artifacts_dir
    )
    results["models"] = model_results
    results["best_model"] = best_model_name

    metrics_path = reports_dir / "training_metrics.json"
    with open(metrics_path, "w", encoding="utf-8") as file_obj:
        json.dump(results, file_obj, indent=2)

    best_model_path = artifacts_dir / "best_model.txt"
    with open(best_model_path, "w", encoding="utf-8") as file_obj:
        file_obj.write(best_model_name or "")

    results["metrics_path"] = str(metrics_path)
    results["best_model_path"] = str(best_model_path)
    return results
