from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from jsonschema import validate

from services.online_scoring.service import (
    build_feature_map,
    build_vector,
    get_scoring_settings,
    load_model_artifact,
    score_event,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_json(path: Path) -> dict:
    with open(path, encoding="utf-8") as file_obj:
        return json.load(file_obj)


def sample_event(**overrides: object) -> dict:
    base_event = {
        "transaction_id": "test_txn_001",
        "event_time": 350,
        "transaction_type": "TRANSFER",
        "amount": 7500.0,
        "source_balance_before": 8000.0,
        "source_balance_after": 0.0,
        "dest_balance_before": 1200.0,
        "dest_balance_after": 8700.0,
        "is_flagged_fraud": False,
        "source_balance_delta": 8000.0,
        "dest_balance_delta": 7500.0,
        "amount_to_source_balance_ratio": 0.9375,
        "source_drained_flag": True,
        "is_transfer_or_cashout": True,
    }
    base_event.update(overrides)
    return base_event


class OnlineScoringTests(unittest.TestCase):
    def setUp(self) -> None:
        self.artifact_path = (
            PROJECT_ROOT
            / "spark_pipeline"
            / "artifacts"
            / "logistic_regression"
            / "model_artifact.json"
        )
        self.model_score_schema = load_json(
            PROJECT_ROOT / "configs" / "schema" / "model_score.json"
        )
        self.fraud_alert_schema = load_json(
            PROJECT_ROOT / "configs" / "schema" / "fraud_alert.json"
        )
        self.enriched_schema = load_json(
            PROJECT_ROOT / "configs" / "schema" / "enriched_transaction.json"
        )
        self.original_model_path = os.environ.get("MODEL_ARTIFACT_PATH")
        os.environ["MODEL_ARTIFACT_PATH"] = str(self.artifact_path)

    def tearDown(self) -> None:
        if self.original_model_path is None:
            os.environ.pop("MODEL_ARTIFACT_PATH", None)
        else:
            os.environ["MODEL_ARTIFACT_PATH"] = self.original_model_path

    def test_schema_files_load(self) -> None:
        self.assertEqual(self.model_score_schema["title"], "ModelScore")
        self.assertEqual(self.fraud_alert_schema["title"], "FraudAlert")
        self.assertEqual(self.enriched_schema["title"], "EnrichedTransaction")

    def test_load_model_artifact_contains_stream_metadata(self) -> None:
        artifact = load_model_artifact()
        self.assertEqual(artifact["model_name"], "logistic_regression")
        self.assertIn("stream_feature_order", artifact)
        self.assertEqual(
            len(artifact["parameters"]["coefficients"]),
            len(artifact["stream_feature_order"]),
        )

    def test_score_event_outputs_validate_against_json_schemas(self) -> None:
        artifact = load_model_artifact()
        event = sample_event()
        validate(instance=event, schema=self.enriched_schema)

        score_record, alert_record = score_event(
            event=event,
            artifact=artifact,
            threshold=0.7,
            model_name="logistic_regression",
        )

        validate(instance=score_record, schema=self.model_score_schema)
        self.assertIsNotNone(alert_record)
        validate(instance=alert_record, schema=self.fraud_alert_schema)

    def test_build_feature_map_derives_missing_fields(self) -> None:
        event = sample_event(
            source_balance_before=1000.0,
            source_balance_after=250.0,
            dest_balance_before=50.0,
            dest_balance_after=800.0,
            amount=750.0,
            transaction_type="CASH_OUT",
            source_drained_flag=False,
            is_transfer_or_cashout=False,
        )
        event.pop("source_balance_delta", None)
        event.pop("dest_balance_delta", None)
        event.pop("amount_to_source_balance_ratio", None)

        feature_map = build_feature_map(event)

        self.assertEqual(feature_map["source_balance_delta"], 750.0)
        self.assertEqual(feature_map["dest_balance_delta"], 750.0)
        self.assertAlmostEqual(feature_map["amount_to_source_balance_ratio"], 0.75)
        self.assertAlmostEqual(feature_map["amount_to_dest_balance_ratio"], 15.0)
        self.assertEqual(feature_map["is_transfer_or_cashout"], 1.0)
        self.assertEqual(feature_map["balance_mismatch_flag"], 0.0)

    def test_build_vector_encodes_transaction_type_features(self) -> None:
        artifact = load_model_artifact()
        event = sample_event(transaction_type="PAYMENT")

        vector, feature_map = build_vector(event, artifact)

        self.assertEqual(len(vector), len(artifact["stream_feature_order"]))
        payment_index = artifact["stream_feature_order"].index("transaction_type__PAYMENT")
        self.assertEqual(vector[payment_index], 1.0)
        cash_out_index = artifact["stream_feature_order"].index("transaction_type__CASH_OUT")
        self.assertEqual(vector[cash_out_index], 0.0)
        self.assertEqual(feature_map["is_transfer_or_cashout"], 1.0)

    def test_flagged_fraud_generates_alert_even_with_high_threshold(self) -> None:
        artifact = load_model_artifact()
        event = sample_event(
            transaction_id="test_txn_002",
            transaction_type="PAYMENT",
            amount=150.0,
            source_balance_before=4000.0,
            source_balance_after=3850.0,
            dest_balance_before=0.0,
            dest_balance_after=0.0,
            source_balance_delta=150.0,
            dest_balance_delta=0.0,
            amount_to_source_balance_ratio=0.0375,
            source_drained_flag=False,
            is_transfer_or_cashout=False,
            is_flagged_fraud=True,
        )

        _, alert_record = score_event(
            event=event,
            artifact=artifact,
            threshold=0.999999,
            model_name="logistic_regression",
        )

        self.assertIsNotNone(alert_record)
        self.assertIn("paysim_flagged_fraud", alert_record["reasons"])

    def test_benign_event_with_high_threshold_emits_no_alert(self) -> None:
        artifact = load_model_artifact()
        event = sample_event(
            transaction_id="test_txn_003",
            transaction_type="PAYMENT",
            amount=50.0,
            source_balance_before=2000.0,
            source_balance_after=1950.0,
            dest_balance_before=0.0,
            dest_balance_after=0.0,
            source_balance_delta=50.0,
            dest_balance_delta=0.0,
            amount_to_source_balance_ratio=0.025,
            source_drained_flag=False,
            is_transfer_or_cashout=False,
            is_flagged_fraud=False,
        )

        score_record, alert_record = score_event(
            event=event,
            artifact=artifact,
            threshold=0.999999,
            model_name="logistic_regression",
        )

        self.assertFalse(score_record["predicted_label"])
        self.assertIsNone(alert_record)

    def test_get_scoring_settings_respects_environment_overrides(self) -> None:
        original_env = {
            key: os.environ.get(key)
            for key in [
                "KAFKA_BOOTSTRAP_SERVERS",
                "KAFKA_ENRICHED_TOPIC",
                "KAFKA_SCORE_TOPIC",
                "KAFKA_ALERT_TOPIC",
                "FRAUD_THRESHOLD",
            ]
        }
        try:
            os.environ["KAFKA_BOOTSTRAP_SERVERS"] = "10.0.0.1:9092"
            os.environ["KAFKA_ENRICHED_TOPIC"] = "custom_enriched"
            os.environ["KAFKA_SCORE_TOPIC"] = "custom_scores"
            os.environ["KAFKA_ALERT_TOPIC"] = "custom_alerts"
            os.environ["FRAUD_THRESHOLD"] = "0.85"

            settings = get_scoring_settings()

            self.assertEqual(settings["bootstrap"], "10.0.0.1:9092")
            self.assertEqual(settings["input_topic"], "custom_enriched")
            self.assertEqual(settings["score_topic"], "custom_scores")
            self.assertEqual(settings["alert_topic"], "custom_alerts")
            self.assertEqual(settings["threshold"], 0.85)
        finally:
            for key, value in original_env.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def test_load_model_artifact_normalizes_legacy_stream_feature_order(self) -> None:
        legacy_artifact = load_json(self.artifact_path)
        legacy_artifact["stream_feature_order"] = legacy_artifact["stream_feature_order"][:-1]

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as tmp_file:
            json.dump(legacy_artifact, tmp_file)
            temp_path = Path(tmp_file.name)

        previous_model_path = os.environ.get("MODEL_ARTIFACT_PATH")
        try:
            os.environ["MODEL_ARTIFACT_PATH"] = str(temp_path)
            artifact = load_model_artifact()
            self.assertEqual(
                len(artifact["stream_feature_order"]),
                len(artifact["parameters"]["coefficients"]),
            )
            self.assertIn(
                "transaction_type__TRANSFER",
                artifact["stream_feature_order"],
            )
        finally:
            temp_path.unlink(missing_ok=True)
            if previous_model_path is None:
                os.environ.pop("MODEL_ARTIFACT_PATH", None)
            else:
                os.environ["MODEL_ARTIFACT_PATH"] = previous_model_path

    def test_random_forest_artifact_uses_debug_tree_fallback(self) -> None:
        rf_artifact_path = (
            PROJECT_ROOT
            / "spark_pipeline"
            / "artifacts"
            / "random_forest"
            / "model_artifact.json"
        )
        previous_model_path = os.environ.get("MODEL_ARTIFACT_PATH")
        try:
            os.environ["MODEL_ARTIFACT_PATH"] = str(rf_artifact_path)
            artifact = load_model_artifact()
            self.assertEqual(artifact["model_name"], "random_forest")
            self.assertTrue(artifact["parameters"]["trees"])

            score_record, alert_record = score_event(
                event=sample_event(),
                artifact=artifact,
                threshold=0.7,
                model_name="random_forest",
            )

            validate(instance=score_record, schema=self.model_score_schema)
            if alert_record is not None:
                validate(instance=alert_record, schema=self.fraud_alert_schema)
        finally:
            if previous_model_path is None:
                os.environ.pop("MODEL_ARTIFACT_PATH", None)
            else:
                os.environ["MODEL_ARTIFACT_PATH"] = previous_model_path


if __name__ == "__main__":
    unittest.main()
