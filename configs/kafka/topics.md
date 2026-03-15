# Kafka Topics Design

## Overview

Topics are designed for clean separation of concerns in the fraud detection pipeline.

---

## Required Topics

### 1. `raw_transactions`

**Purpose:** Ingest raw transaction events from PaySim replay.

| Property | Value |
|----------|-------|
| Partitions | 6 |
| Replication Factor | 1 (local) / 3 (production) |
| Retention | 7 days |
| Key | `transaction_id` (for ordering) |
| Value | JSON (TransactionEvent schema) |

**Producers:** Transaction Replay Service  
**Consumers:** Flink streaming job, Spark (batch backfill)

---

### 2. `enriched_transactions`

**Purpose:** Transactions with real-time features computed by Flink.

| Property | Value |
|----------|-------|
| Partitions | 6 |
| Replication Factor | 1 (local) / 3 (production) |
| Retention | 7 days |
| Key | `transaction_id` |
| Value | JSON (TransactionEvent + features) |

**Producers:** Flink streaming job  
**Consumers:** Monitoring, dashboards, downstream analytics

---

### 3. `model_scores`

**Purpose:** ML model fraud scores emitted by Flink.

| Property | Value |
|----------|-------|
| Partitions | 6 |
| Replication Factor | 1 (local) / 3 (production) |
| Retention | 7 days |
| Key | `transaction_id` |
| Value | JSON (score, model_version, features) |

**Producers:** Flink streaming job (Phase 4+)  
**Consumers:** Alert aggregation, monitoring

---

### 4. `fraud_alerts`

**Purpose:** Fraud alerts from rules and/or ML scoring.

| Property | Value |
|----------|-------|
| Partitions | 6 |
| Replication Factor | 1 (local) / 3 (production) |
| Retention | 30 days |
| Key | `transaction_id` |
| Value | JSON (alert details, rule/model, severity) |

**Producers:** Flink streaming job  
**Consumers:** Alert handlers, monitoring, dashboards

---

### 5. `dead_letter_events`

**Purpose:** Malformed or failed events for debugging.

| Property | Value |
|----------|-------|
| Partitions | 1 |
| Replication Factor | 1 |
| Retention | 14 days |
| Key | null |
| Value | Raw message + error metadata |

**Producers:** Flink (on parse failure), Replay Service (on send failure)  
**Consumers:** Debugging, manual review

---

## Partitioning Strategy

- **raw_transactions, enriched_transactions, model_scores:** Partition by `source_account` hash for locality (same account → same partition).
- **fraud_alerts:** Partition by `transaction_id` for even distribution.
- **dead_letter_events:** Single partition (low volume).

---

## Topic Creation Script

Topics are created automatically by the replay service or via `scripts/create_topics.sh` when Kafka starts.
