"""Gradio app for local fraud scoring demos and report summaries."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import gradio as gr

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from services.online_scoring.service import load_model_artifact, score_event  # noqa: E402


def _read_json(path: Path) -> dict | list | None:
    if not path.exists():
        return None
    with open(path, encoding="utf-8") as file_obj:
        return json.load(file_obj)


def load_metrics_markdown() -> str:
    training = _read_json(PROJECT_ROOT / "monitoring" / "reports" / "training_metrics.json")
    backtesting = _read_json(
        PROJECT_ROOT / "monitoring" / "reports" / "backtesting_metrics.json"
    )
    lines = ["## Metrics Snapshot"]
    if isinstance(training, dict):
        lines.extend(
            [
                "",
                "### Training",
                f"- data path: `{training.get('data_path', 'n/a')}`",
                f"- best saved artifact: `{training.get('best_model', 'n/a')}`",
            ]
        )
        models = training.get("models", {})
        for model_name in ("logistic_regression", "random_forest"):
            test_metrics = models.get(model_name, {}).get("test", {})
            if test_metrics:
                lines.append(
                    f"- {model_name}: precision `{test_metrics.get('precision', 0.0):.4f}`, "
                    f"recall `{test_metrics.get('recall', 0.0):.4f}`, "
                    f"PR-AUC `{test_metrics.get('pr_auc', 0.0):.4f}`"
                )
    else:
        lines.extend(["", "Training report not found. Run `python scripts/train_model.py` first."])

    if isinstance(backtesting, dict):
        lines.extend(
            [
                "",
                "### Backtesting",
                f"- total rows: `{backtesting.get('num_rows', 'n/a')}`",
                f"- windows evaluated: `{len(backtesting.get('windows', []))}`",
            ]
        )
        for window in backtesting.get("windows", []):
            lines.append(
                f"- window {window.get('window_index')}: best model `{window.get('best_model', 'n/a')}`"
            )
    else:
        lines.extend(
            ["", "Backtesting report not found. Run `python scripts/run_backtesting.py` first."]
        )
    return "\n".join(lines)


def load_artifact_markdown() -> str:
    artifact = load_model_artifact()
    labels = artifact.get("transaction_type_labels", [])
    features = artifact.get("stream_feature_order", [])
    return "\n".join(
        [
            "## Online Scoring Artifact",
            f"- model: `{artifact.get('model_name', 'n/a')}`",
            f"- estimator: `{artifact.get('estimator_class', 'n/a')}`",
            f"- artifact path: `{artifact.get('artifact_path', 'n/a')}`",
            f"- numeric feature count: `{len(artifact.get('numeric_features', []))}`",
            f"- stream feature count: `{len(features)}`",
            f"- transaction labels: `{', '.join(labels)}`",
        ]
    )


def score_manual_transaction(
    transaction_type: str,
    amount: float,
    source_balance_before: float,
    source_balance_after: float,
    dest_balance_before: float,
    dest_balance_after: float,
    event_time: int,
    is_flagged_fraud: bool,
    transaction_id: str,
    threshold: float,
) -> tuple[str, str, str]:
    artifact = load_model_artifact()
    clean_transaction_id = transaction_id.strip() or "demo_txn_001"
    event = {
        "transaction_id": clean_transaction_id,
        "event_time": int(event_time),
        "transaction_type": transaction_type,
        "amount": float(amount),
        "source_balance_before": float(source_balance_before),
        "source_balance_after": float(source_balance_after),
        "dest_balance_before": float(dest_balance_before),
        "dest_balance_after": float(dest_balance_after),
        "is_flagged_fraud": bool(is_flagged_fraud),
        "source_balance_delta": float(source_balance_before) - float(source_balance_after),
        "dest_balance_delta": float(dest_balance_after) - float(dest_balance_before),
        "amount_to_source_balance_ratio": (
            float(amount) / float(source_balance_before)
            if float(source_balance_before) > 0
            else 1.0
        ),
        "source_drained_flag": float(source_balance_after) <= 0,
        "is_transfer_or_cashout": transaction_type in {"TRANSFER", "CASH_OUT"},
    }
    score_record, alert_record = score_event(
        event=event,
        artifact=artifact,
        threshold=float(threshold),
        model_name=artifact.get("model_name", "logistic_regression"),
    )
    summary = [
        "## Prediction",
        f"- transaction: `{clean_transaction_id}`",
        f"- predicted fraud: `{score_record['predicted_label']}`",
        f"- fraud probability: `{score_record['fraud_probability']:.6f}`",
        f"- threshold: `{score_record['threshold']:.2f}`",
        f"- raw score: `{score_record['raw_score']:.6f}`",
        f"- alert generated: `{alert_record is not None}`",
    ]
    if alert_record:
        summary.append(f"- alert severity: `{alert_record['severity']}`")
        summary.append(f"- alert reasons: `{', '.join(alert_record['reasons'])}`")
    return (
        "\n".join(summary),
        json.dumps(score_record, indent=2),
        json.dumps(alert_record, indent=2) if alert_record else "null",
    )


def build_app() -> gr.Blocks:
    with gr.Blocks(title="Fraud Detection Demo") as demo:
        gr.Markdown("# Fraud Detection Demo")
        gr.Markdown(
            "Explore the saved model artifact, inspect metrics, and manually score "
            "PaySim-style transactions without starting Kafka."
        )

        with gr.Tab("Manual Scoring"):
            with gr.Row():
                transaction_type = gr.Dropdown(
                    choices=["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"],
                    value="TRANSFER",
                    label="Transaction Type",
                )
                amount = gr.Number(value=7500, label="Amount")
                event_time = gr.Number(value=350, precision=0, label="Event Time")
                threshold = gr.Slider(
                    minimum=0.1, maximum=0.99, value=0.7, step=0.01, label="Fraud Threshold"
                )
            with gr.Row():
                source_before = gr.Number(value=8000, label="Source Balance Before")
                source_after = gr.Number(value=0, label="Source Balance After")
                dest_before = gr.Number(value=1200, label="Destination Balance Before")
                dest_after = gr.Number(value=8700, label="Destination Balance After")
            with gr.Row():
                flagged = gr.Checkbox(value=False, label="PaySim Flagged Fraud")
                transaction_id = gr.Textbox(value="demo_txn_001", label="Transaction ID")
            run_button = gr.Button("Score Transaction", variant="primary")
            prediction = gr.Markdown()
            score_json = gr.Code(label="Score Record", language="json")
            alert_json = gr.Code(label="Alert Record", language="json")
            gr.Examples(
                examples=[
                    ["TRANSFER", 7500, 8000, 0, 1200, 8700, 350, False, "demo_txn_001", 0.7],
                    ["PAYMENT", 150, 4000, 3850, 0, 0, 350, False, "demo_txn_002", 0.7],
                    ["CASH_OUT", 9800, 9800, 0, 0, 9800, 351, True, "demo_txn_003", 0.7],
                ],
                inputs=[
                    transaction_type,
                    amount,
                    source_before,
                    source_after,
                    dest_before,
                    dest_after,
                    event_time,
                    flagged,
                    transaction_id,
                    threshold,
                ],
            )
            run_button.click(
                fn=score_manual_transaction,
                inputs=[
                    transaction_type,
                    amount,
                    source_before,
                    source_after,
                    dest_before,
                    dest_after,
                    event_time,
                    flagged,
                    transaction_id,
                    threshold,
                ],
                outputs=[prediction, score_json, alert_json],
            )

        with gr.Tab("Metrics Snapshot"):
            metrics_md = gr.Markdown(value=load_metrics_markdown())
            refresh_metrics = gr.Button("Refresh Metrics")
            refresh_metrics.click(fn=load_metrics_markdown, outputs=metrics_md)

        with gr.Tab("Artifact Details"):
            artifact_md = gr.Markdown(value=load_artifact_markdown())
            refresh_artifact = gr.Button("Reload Artifact")
            refresh_artifact.click(fn=load_artifact_markdown, outputs=artifact_md)

    return demo


def launch() -> None:
    app = build_app()
    app.launch()


if __name__ == "__main__":
    launch()
