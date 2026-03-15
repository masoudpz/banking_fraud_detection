# Hybrid Real-Time Fraud Detection Platform

Production-style fraud detection project built on the PaySim dataset with Kafka for streaming, Flink for real-time enrichment, and Spark for batch training and historical backtesting.

## What This Project Does

This repository simulates a fraud platform that mixes offline model development with online scoring:

- Replays PaySim transactions into Kafka as a live event stream.
- Enriches events in Flink with stream-friendly fraud features.
- Trains fraud models in Spark on historical data.
- Scores enriched transactions online and emits model scores plus fraud alerts.
- Evaluates retraining behavior through rolling-window backtesting.

## Architecture

```text
PaySim CSV
   |
   v
Replay Service
   |
   v
Kafka: raw_transactions
   |
   v
Flink Enrichment Job
   |
   v
Kafka: enriched_transactions
   |
   +------------------------+
   |                        |
   v                        v
Online Scoring          Spark Training / Backtesting
   |                        |
   v                        v
Kafka: model_scores     Model artifacts
Kafka: fraud_alerts     Metrics reports
```

More detail:

- `docs/architecture.md` explains the data flow and design decisions.
- `docs/results.md` summarizes the training and backtesting outcomes.
- `docs/runbook.md` lists the local and Docker execution commands.
- `configs/kafka/topics.md` documents the Kafka topic contract.

## Tech Stack

- Kafka + Zookeeper for event transport
- PyFlink for streaming enrichment
- PySpark for offline feature engineering, training, and backtesting
- Docker Compose for local Kafka infrastructure
- Gradio for lightweight local demos and monitoring views

## Prerequisites

- Python 3.10+
- Docker Desktop
- Java available for PyFlink and PySpark runs

## Quick Start

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Prepare data

If you do not yet have the full PaySim CSV, generate a small sample:

```bash
python scripts/generate_sample_data.py
```

To use the full dataset, download `PS_20174392719_1491204439457_log.csv` from
[PaySim1 on Kaggle](https://www.kaggle.com/datasets/ealaxi/paysim1) and place it at:

```text
data/raw/PS_20174392719_1491204439457_log.csv
```

That path is relative to the project root, so on this repo it resolves to:

```text
<project-root>/data/raw/PS_20174392719_1491204439457_log.csv
```

The code looks for the full dataset in this order:

1. `PAYSIM_DATA_PATH` environment variable
2. `data.paysim_path` in `configs/app/defaults.yaml`
3. `data/sample_path` as a fallback if the full CSV is missing

If you keep the CSV somewhere else, either:

- set `PAYSIM_DATA_PATH` to the absolute file path, or
- update `data.paysim_path` in `configs/app/defaults.yaml`

Example PowerShell override:

```powershell
$env:PAYSIM_DATA_PATH="D:\Datasets\PS_20174392719_1491204439457_log.csv"
```

### 3. Download the Flink Kafka connector

Windows:

```powershell
.\flink_jobs\lib\download_connector.ps1
```

Linux or macOS:

```bash
./flink_jobs/lib/download_connector.sh
```

### 4. Start Kafka and Zookeeper

Windows:

```powershell
.\scripts\start_kafka.ps1
```

Linux or macOS:

```bash
./scripts/start_kafka.sh
```

### 5. Replay transactions

Sample test run:

```bash
python scripts/replay_data.py --max-rows 1000 --speed 3600
```

### 6. Run the Flink enrichment job

In a second terminal:

```bash
python flink_jobs/enrichment_job.py
```

### 7. Verify enriched output

In a third terminal:

```bash
python scripts/consume_enriched.py --max 5
```

## Running The Full Pipeline

### Phase 1: Replay to Kafka

Purpose: turn PaySim rows into `raw_transactions`.

```bash
python scripts/replay_data.py --speed 3600
```

### Phase 2: Streaming Enrichment

Purpose: convert raw events into append-only enriched events on `enriched_transactions`.

Derived features currently include:

- `source_balance_delta`
- `dest_balance_delta`
- `amount_to_source_balance_ratio`
- `source_drained_flag`
- `is_transfer_or_cashout`

Run:

```bash
python flink_jobs/enrichment_job.py
```

### Phase 3: Batch Training

Purpose: train offline fraud models and export reusable artifacts.

Current models:

- Logistic Regression baseline
- Random Forest classifier

Run:

```bash
python scripts/train_model.py
```

Outputs:

- `spark_pipeline/artifacts/`
- `monitoring/reports/training_metrics.json`

### Phase 4: Online Scoring

Purpose: load the exported logistic artifact and score live enriched transactions.

Run locally:

```bash
python scripts/run_online_scoring.py
```

Consume outputs:

```bash
python scripts/consume_model_scores.py --max 5
python scripts/consume_alerts.py --max 5
```

Docker alternatives:

```powershell
.\scripts\run_online_scoring_in_docker.ps1
.\scripts\consume_scores_in_docker.ps1
.\scripts\consume_alerts_in_docker.ps1
```

### Phase 5: Backtesting and Retraining

Purpose: simulate periodic retraining across historical windows and compare model stability.

Run:

```bash
python scripts/run_backtesting.py
```

Outputs:

- `monitoring/reports/backtesting_metrics.json`
- `spark_pipeline/artifacts/retraining/retraining_manifest.json`

### Phase 6: Demo UI and Validation

Purpose: provide a lightweight local UI for model exploration and add sanity checks around scoring outputs.

Run the Gradio demo:

```bash
python scripts/run_gradio_app.py
```

Run the lightweight tests:

```bash
python -m unittest discover -s tests
```

## Results Snapshot

### Training on the full dataset

Highlights from `monitoring/reports/training_metrics.json`:

- Logistic Regression test precision: `1.0000`
- Logistic Regression test recall: `0.9990`
- Random Forest test precision: `0.9998`
- Random Forest test recall: `0.9998`

The batch training report selected `logistic_regression` as the best saved artifact, but the margin between both models is extremely small on the final train/validation/test split.

### Backtesting interpretation

Highlights from `monitoring/reports/backtesting_metrics.json`:

- Random Forest was the best model in both retraining windows.
- Logistic Regression achieved perfect recall in both windows, but in the first test window it produced many more false positives.
- Random Forest stayed much more stable across windows while keeping recall at or near `1.0`.

Practical takeaway:

- `random_forest` is the stronger offline model based on historical window stability.
- `logistic_regression` remains the deployed online scorer because it is simpler to export and execute in a lightweight Python streaming service.

This is a realistic engineering tradeoff: best offline model vs easiest online deployment.

## Windows and Docker Notes

This project was developed with Windows in mind. A few practical rules matter:

- Prefer `127.0.0.1:9092` over `localhost:9092` for Kafka on Windows.
- If host networking cannot reach Kafka, use the Docker helper scripts instead of debugging DNS first.
- PyFlink needs Java available in the execution environment.

If local host access to Kafka fails:

```bash
python scripts/check_kafka.py
```

Fallback Docker workflow:

1. `docker compose up -d`
2. `.\scripts\replay_in_docker.ps1`
3. `.\scripts\run_flink_in_docker.ps1`
4. `.\scripts\consume_in_docker.ps1`

## Configuration

Defaults live in `configs/app/defaults.yaml`.

Common overrides:

- `KAFKA_BOOTSTRAP_SERVERS`
- `PAYSIM_DATA_PATH`
- `REPLAY_SPEED`
- `REPLAY_MAX_ROWS`

## Repository Layout

```text
configs/                 configuration, schemas, topic contracts
data/                    sample and raw datasets
docs/                    architecture and results notes
flink_jobs/              PyFlink enrichment job and connector setup
monitoring/reports/      training and backtesting outputs
scripts/                 runnable entry points and helper scripts
services/                replay and online scoring services
spark_pipeline/          Spark features, training, and backtesting
```

## Current Scope And Future Work

Implemented now:

- Kafka replay pipeline
- Flink append-only enrichment
- Spark training and artifact export
- Online scoring and alert emission
- Rolling-window backtesting and retraining manifest
- Gradio demo for local scoring and metrics inspection
- Lightweight tests for artifact loading and score/alert schema validation

Natural next extensions:

- Replace the simplified Flink feature set with richer stateful window features
- Extend the Gradio app to consume live Kafka topics
- Add broader automated tests for replay and enrichment paths
- Add dashboards or metrics sinks for runtime observability
