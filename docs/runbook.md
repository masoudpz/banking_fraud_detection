# Runbook

## Typical Local Workflow

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

### 2. Download the Flink Kafka connector

Windows:

```powershell
.\flink_jobs\lib\download_connector.ps1
```

Linux or macOS:

```bash
./flink_jobs/lib/download_connector.sh
```

### 3. Start Kafka

Windows:

```powershell
.\scripts\start_kafka.ps1
```

Linux or macOS:

```bash
./scripts/start_kafka.sh
```

### 4. Replay data

Sample data:

```bash
python scripts/replay_data.py --max-rows 1000 --speed 3600
```

Full dataset:

```bash
python scripts/replay_data.py --speed 3600
```

### 5. Run the Flink enrichment job

```bash
python flink_jobs/enrichment_job.py
```

### 6. Consume enriched events

```bash
python scripts/consume_enriched.py --max 5
```

### 7. Train offline models

This regenerates both model artifacts. The online scoring service now defaults to the
Random Forest artifact at `spark_pipeline/artifacts/random_forest/model_artifact.json`.

```bash
python scripts/train_model.py
```

### 8. Run online scoring

The scoring service now uses Random Forest by default. Re-run Step 7 first if you
changed the training code or want to refresh the exported tree artifact.

```bash
python scripts/run_online_scoring.py
```

### 9. Consume scores and alerts

```bash
python scripts/consume_model_scores.py --max 5
python scripts/consume_alerts.py --max 5
```

### 10. Run backtesting

```bash
python scripts/run_backtesting.py
```

### 11. Run the Gradio demo

```bash
python scripts/run_gradio_app.py
```

### 12. Run the lightweight validation tests

```bash
python -m unittest discover -s tests
```

## Docker Fallback Workflow

Use this when Windows host networking cannot reach Kafka cleanly.

### Start infrastructure

```powershell
docker compose up -d
```

### Replay in Docker

```powershell
.\scripts\replay_in_docker.ps1
```

### Run Flink in Docker

```powershell
.\scripts\run_flink_in_docker.ps1
```

### Consume enriched events in Docker

```powershell
.\scripts\consume_in_docker.ps1
```

### Run online scoring in Docker

```powershell
.\scripts\run_online_scoring_in_docker.ps1
```

### Consume outputs in Docker

```powershell
.\scripts\consume_scores_in_docker.ps1
.\scripts\consume_alerts_in_docker.ps1
```

## Common Checks

Check Kafka reachability from the host:

```bash
python scripts/check_kafka.py
```

Useful reports after training and backtesting:

- `monitoring/reports/training_metrics.json`
- `monitoring/reports/backtesting_metrics.json`
- `spark_pipeline/artifacts/retraining/retraining_manifest.json`

Useful local demo entry point:

- `scripts/run_gradio_app.py`

## Common Notes

- `--max 5` only prints five messages by design.
- `127.0.0.1:9092` is preferred over `localhost:9092` on Windows.
- The Flink job is expected to keep running while it is consuming and producing stream data.
- If the full PaySim file is absent, the project falls back to the sample CSV where supported.
