"""Kafka-based online scoring service for enriched transactions."""

from __future__ import annotations

import json
import math
import os
import sys
import time
import uuid
from pathlib import Path

import yaml
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))


def load_config() -> dict:
    config_path = PROJECT_ROOT / "configs" / "app" / "defaults.yaml"
    if not config_path.exists():
        return {}
    with open(config_path, encoding="utf-8") as file_obj:
        return yaml.safe_load(file_obj) or {}


def resolve_model_artifact(config: dict) -> Path:
    scoring = config.get("scoring", {})
    path = Path(
        os.getenv("MODEL_ARTIFACT_PATH", scoring.get("model_artifact_path", ""))
    )
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    if not path.exists():
        raise FileNotFoundError(
            f"Model artifact not found at {path}. Re-run Phase 3 training first."
        )
    return path


def _normalize_stream_feature_order(artifact: dict) -> dict:
    """Backfill missing categorical stream features in older artifacts."""
    parameters = artifact.get("parameters", {})
    coefficients = parameters.get("coefficients", [])
    stream_feature_order = list(artifact.get("stream_feature_order", []))
    if not coefficients or len(coefficients) == len(stream_feature_order):
        artifact["stream_feature_order"] = stream_feature_order
        return artifact

    categorical_feature = str(artifact.get("categorical_feature", "transaction_type"))
    known_labels = [
        f"{categorical_feature}__{label}"
        for label in artifact.get("transaction_type_labels", [])
    ]
    existing_labels = set(
        name
        for name in stream_feature_order
        if name.startswith(f"{categorical_feature}__")
    )
    for feature_name in known_labels:
        if len(stream_feature_order) >= len(coefficients):
            break
        if feature_name not in existing_labels:
            stream_feature_order.append(feature_name)
            existing_labels.add(feature_name)

    # Preserve scorer compatibility even if a future artifact shape differs.
    while len(stream_feature_order) < len(coefficients):
        stream_feature_order.append(
            f"{categorical_feature}__UNKNOWN_{len(stream_feature_order)}"
        )

    artifact["stream_feature_order"] = stream_feature_order
    return artifact


def load_model_artifact() -> dict:
    config = load_config()
    artifact_path = resolve_model_artifact(config)
    with open(artifact_path, encoding="utf-8") as file_obj:
        artifact = json.load(file_obj)
    if "stream_feature_order" not in artifact:
        raise ValueError(
            "Model artifact is missing Phase 4 metadata. Re-run `python scripts/train_model.py` "
            "to regenerate the logistic regression artifact with stream_feature_order."
        )
    artifact = _normalize_stream_feature_order(artifact)
    parameters = artifact.get("parameters", {})
    if artifact.get("model_name") == "random_forest" and not parameters.get("trees"):
        debug_path = artifact.get("trees_debug_path")
        if debug_path:
            from random_forest_utils import parse_random_forest_debug_string

            resolved_debug_path = Path(debug_path)
            if not resolved_debug_path.is_absolute():
                resolved_debug_path = PROJECT_ROOT / resolved_debug_path
            if resolved_debug_path.exists():
                with open(resolved_debug_path, encoding="utf-8") as file_obj:
                    parameters["trees"] = parse_random_forest_debug_string(
                        file_obj.read()
                    )
                artifact["parameters"] = parameters
    artifact["artifact_path"] = str(artifact_path)
    return artifact


def get_scoring_settings() -> dict:
    config = load_config()
    scoring = config.get("scoring", {})
    kafka = config.get("kafka", {})
    return {
        "bootstrap": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            kafka.get("bootstrap_servers", "127.0.0.1:9092"),
        ),
        "input_topic": os.getenv(
            "KAFKA_ENRICHED_TOPIC",
            kafka.get("enriched_transactions_topic", "enriched_transactions"),
        ),
        "score_topic": os.getenv(
            "KAFKA_SCORE_TOPIC", scoring.get("score_topic", "model_scores")
        ),
        "alert_topic": os.getenv(
            "KAFKA_ALERT_TOPIC", scoring.get("alert_topic", "fraud_alerts")
        ),
        "threshold": float(
            os.getenv("FRAUD_THRESHOLD", scoring.get("probability_threshold", 0.7))
        ),
        "model_name": scoring.get("model_name", "logistic_regression"),
    }


def build_feature_map(event: dict) -> dict[str, float]:
    source_before = float(event.get("source_balance_before", 0.0) or 0.0)
    source_after = float(event.get("source_balance_after", 0.0) or 0.0)
    dest_before = float(event.get("dest_balance_before", 0.0) or 0.0)
    dest_after = float(event.get("dest_balance_after", 0.0) or 0.0)
    amount = float(event.get("amount", 0.0) or 0.0)
    source_delta = float(
        event.get("source_balance_delta", source_before - source_after) or 0.0
    )
    dest_delta = float(
        event.get("dest_balance_delta", dest_after - dest_before) or 0.0
    )

    return {
        "event_time": float(event.get("event_time", 0.0) or 0.0),
        "amount": amount,
        "source_balance_before": source_before,
        "source_balance_after": source_after,
        "dest_balance_before": dest_before,
        "dest_balance_after": dest_after,
        "is_flagged_fraud": 1.0 if event.get("is_flagged_fraud") else 0.0,
        "source_balance_delta": source_delta,
        "dest_balance_delta": dest_delta,
        "amount_to_source_balance_ratio": float(
            event.get(
                "amount_to_source_balance_ratio",
                amount / source_before if source_before > 0 else 1.0,
            )
            or 0.0
        ),
        "amount_to_dest_balance_ratio": (
            amount / dest_before if dest_before > 0 else 1.0
        ),
        "source_drained_flag": 1.0
        if event.get("source_drained_flag") or source_after <= 0
        else 0.0,
        "is_transfer_or_cashout": 1.0
        if event.get("is_transfer_or_cashout")
        or str(event.get("transaction_type", "")).upper() in {"TRANSFER", "CASH_OUT"}
        else 0.0,
        "balance_mismatch_flag": 1.0
        if abs(source_delta - amount) > 1e-6
        else 0.0,
    }


def build_vector(event: dict, artifact: dict) -> tuple[list[float], dict[str, float]]:
    feature_map = build_feature_map(event)
    transaction_type = str(event.get("transaction_type", "")).upper()
    vector = []
    for feature_name in artifact["stream_feature_order"]:
        if feature_name.startswith("transaction_type__"):
            label = feature_name.split("__", 1)[1]
            vector.append(1.0 if transaction_type == label else 0.0)
        else:
            vector.append(float(feature_map.get(feature_name, 0.0)))
    return vector, feature_map


def sigmoid(value: float) -> float:
    return 1.0 / (1.0 + math.exp(-value))


def score_random_forest(vector: list[float], artifact: dict) -> float:
    """Return the weighted average of tree votes for the positive class."""
    from random_forest_utils import evaluate_random_forest_tree

    parameters = artifact.get("parameters", {})
    trees = parameters.get("trees", [])
    weights = parameters.get("tree_weights", [])

    if not trees:
        raise ValueError(
            "Random Forest artifact is missing exported trees. Re-run `python scripts/train_model.py` "
            "to regenerate the artifact, or keep the `trees.txt` debug file beside it."
        )

    if not weights:
        weights = [1.0] * len(trees)

    total_weight = float(sum(weights))
    weighted_votes = sum(
        float(weight) * evaluate_random_forest_tree(tree, vector)
        for tree, weight in zip(trees, weights)
    )
    return weighted_votes / total_weight if total_weight else 0.0


def score_event(event: dict, artifact: dict, threshold: float, model_name: str) -> tuple[dict, dict | None]:
    vector, feature_map = build_vector(event, artifact)
    if artifact.get("model_name") == "random_forest":
        probability = score_random_forest(vector, artifact)
        raw_score = probability
    else:
        coefficients = artifact["parameters"]["coefficients"]
        intercept = float(artifact["parameters"]["intercept"])
        raw_score = intercept + sum(
            weight * value for weight, value in zip(coefficients, vector)
        )
        probability = sigmoid(raw_score)
    predicted = probability >= threshold

    score_record = {
        "transaction_id": event["transaction_id"],
        "event_time": int(event["event_time"]),
        "model_name": model_name,
        "model_version": Path(artifact["artifact_path"]).name,
        "raw_score": raw_score,
        "fraud_probability": probability,
        "threshold": threshold,
        "predicted_label": predicted,
        "feature_values": feature_map,
    }

    alert_record = None
    reasons = []
    if predicted:
        reasons.append("model_threshold_exceeded")
    if feature_map["source_drained_flag"] >= 1.0 and feature_map["is_transfer_or_cashout"] >= 1.0:
        reasons.append("source_drained_after_transfer_or_cashout")
    if feature_map["is_flagged_fraud"] >= 1.0:
        reasons.append("paysim_flagged_fraud")

    if reasons:
        alert_record = {
            "alert_id": str(uuid.uuid4()),
            "transaction_id": event["transaction_id"],
            "event_time": int(event["event_time"]),
            "alert_type": "hybrid_model_alert",
            "severity": "high" if probability >= max(threshold, 0.9) else "medium",
            "fraud_probability": probability,
            "model_name": model_name,
            "reasons": reasons,
        }

    return score_record, alert_record


def build_consumer(bootstrap: str, topic: str) -> KafkaConsumer:
    for attempt in range(1, 6):
        try:
            return KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap,
                auto_offset_reset="earliest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=30000,
            )
        except NoBrokersAvailable:
            if attempt == 5:
                raise
            print(f"Kafka not ready yet ({attempt}/5). Retrying in 10 seconds...")
            time.sleep(10)
    raise RuntimeError("Could not connect to Kafka")


def build_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        request_timeout_ms=30000,
        api_version_auto_timeout_ms=30000,
    )


def run() -> None:
    artifact = load_model_artifact()
    settings = get_scoring_settings()

    print("Starting online scoring service...")
    print(f"  Input topic: {settings['input_topic']}")
    print(f"  Score topic: {settings['score_topic']}")
    print(f"  Alert topic: {settings['alert_topic']}")
    print(f"  Kafka: {settings['bootstrap']}")
    print(f"  Model artifact: {artifact['artifact_path']}")

    consumer = build_consumer(settings["bootstrap"], settings["input_topic"])
    producer = build_producer(settings["bootstrap"])

    scored = 0
    try:
        for msg in consumer:
            event = msg.value
            score_record, alert_record = score_event(
                event,
                artifact,
                settings["threshold"],
                settings["model_name"],
            )
            producer.send(
                settings["score_topic"],
                key=score_record["transaction_id"],
                value=score_record,
            )
            if alert_record:
                producer.send(
                    settings["alert_topic"],
                    key=alert_record["transaction_id"],
                    value=alert_record,
                )
            scored += 1
            if scored % 1000 == 0:
                print(f"Scored {scored} events")
        producer.flush()
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
