# Architecture Notes

## Goal

This project demonstrates a hybrid fraud detection system where streaming infrastructure handles live event processing while batch infrastructure handles model development, evaluation, and retraining.

## End-To-End Flow

```text
PaySim CSV
   |
   v
Replay service
   |
   v
Kafka topic: raw_transactions
   |
   v
Flink enrichment job
   |
   v
Kafka topic: enriched_transactions
   |
   +-----------------------------+
   |                             |
   v                             v
Online scoring service       Spark training/backtesting
   |                             |
   v                             v
model_scores + fraud_alerts  Model artifacts + reports
```

## Components

### Replay service

Location: `services/replay_service/`

Responsibilities:

- Load PaySim rows from the full dataset or sample dataset.
- Convert rows into the shared raw event contract.
- Publish events to Kafka with controllable replay speed.

This is the entry point that turns a static CSV into a pseudo-live stream.

### Kafka layer

Location: `configs/kafka/topics.md`

Responsibilities:

- Decouple replay, enrichment, scoring, and analytics stages.
- Preserve replayability and topic-level boundaries.
- Provide separate streams for raw events, enriched events, scores, and alerts.

Core topics:

- `raw_transactions`
- `enriched_transactions`
- `model_scores`
- `fraud_alerts`
- `dead_letter_events`

### Flink enrichment

Location: `flink_jobs/enrichment_job.py`

Responsibilities:

- Read `raw_transactions`.
- Derive stream-friendly fraud features.
- Preserve event-time fields for downstream logic.
- Write append-only enriched events to `enriched_transactions`.

Current derived features:

- `source_balance_delta`
- `dest_balance_delta`
- `amount_to_source_balance_ratio`
- `source_drained_flag`
- `is_transfer_or_cashout`

The current implementation intentionally favors operational simplicity over fully stateful window-heavy logic. That keeps the local learning project stable while still preserving the streaming architecture pattern.

### Spark training

Location: `spark_pipeline/training.py`

Responsibilities:

- Load historical PaySim data.
- Build offline feature sets.
- Perform time-based train, validation, and test splitting.
- Train baseline and stronger fraud models.
- Export lightweight model artifacts and evaluation reports.

Current trained models:

- Logistic Regression
- Random Forest

Artifacts are written as plain files instead of Spark-native model directories to avoid Windows `HADOOP_HOME` and `winutils.exe` issues during local development.

### Online scoring

Location: `services/online_scoring/service.py`

Responsibilities:

- Load the exported logistic regression artifact.
- Convert enriched transactions into ordered feature vectors.
- Produce model score events and threshold-based alerts.

This service is intentionally lightweight and Python-native so that it is easy to run locally and in Docker without depending on a full Spark runtime in the serving path.

### Backtesting and retraining

Location: `spark_pipeline/backtesting.py`

Responsibilities:

- Build rolling historical windows.
- Retrain models per window.
- Compare validation and test behavior across time.
- Produce a retraining manifest for the best model in each window.

This is the part of the project that moves beyond a single train/test split and starts answering whether the model choice remains stable over time.

## Design Decisions

### Why Kafka

- Clear contracts between stages
- Easy replay of historical data
- Good fit for stream/batch hybrid design

### Why Flink

- Natural place for real-time feature derivation
- Strong event-time mental model
- Useful stepping stone toward richer stateful features later

### Why Spark

- Good for historical training and backtesting
- Familiar MLlib workflow for baseline fraud models
- Easy local experimentation on large tabular data

### Why logistic regression online

The backtests show that random forest is the stronger offline model, but the online scorer currently uses logistic regression because:

- It exports cleanly to a small JSON artifact.
- It is easy to reproduce in plain Python.
- It avoids introducing a heavier serving runtime in the streaming path.

This reflects a common production tradeoff: the easiest model to serve is not always the strongest model offline.

### Why Gradio is a good fit here

The implementation plan explicitly prefers Gradio for any UI or API layer. Phase 6 now includes a lightweight local Gradio demo that exposes:

- live fraud scores
- recent alerts
- model metadata
- backtest summaries

The current app is intentionally simple and local-first. It scores manually entered transactions offline using the exported logistic regression artifact and reads the generated metrics reports from disk.

## Known Constraints

- Windows Docker networking can require using `127.0.0.1` instead of `localhost`.
- PyFlink requires Java to be available.
- The current Flink feature set is intentionally simplified to remain append-only and stable in a local setup.
- Online scoring currently serves only the logistic artifact, not the random forest artifact.
- The Gradio app is an offline demo and does not yet stream directly from Kafka topics.

## Recommended Next Evolution

- Expand Flink features to richer keyed-state and windowed statistics.
- Add a Gradio app for monitoring and score inspection.
- Add tests around schema compatibility and artifact loading.
- Add runtime metrics and dashboarding around alert rates and score drift.
