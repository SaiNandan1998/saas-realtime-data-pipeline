# SaaS Real-time Data Pipeline: CDC + Event Streaming → Lakehouse → Warehouse

[![CI](https://github.com/SaiNandan1998/saas-realtime-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SaiNandan1998/saas-realtime-data-pipeline/actions/workflows/ci.yml)
![Spark](https://img.shields.io/badge/Spark-Structured%20Streaming%203.5-E25A1C) ![Kafka](https://img.shields.io/badge/Kafka-Redpanda-black) ![Debezium](https://img.shields.io/badge/CDC-Debezium-91D443) ![Iceberg](https://img.shields.io/badge/Lakehouse-Apache%20Iceberg-4B8BBE) ![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

**Built by Sai Nandan Ponakala** · [Portfolio](https://sainandan1998.github.io/?ref=github-pipeline) · [LinkedIn](https://www.linkedin.com/in/lakshmisainandan-ponakala/)
A production-style streaming pipeline for a fictional B2B SaaS company. It captures **every change in the operational Postgres database (CDC)** and a **high-volume product-usage event stream**. Both are processed with **Spark Structured Streaming** into an **Apache Iceberg** lakehouse (bronze → silver → gold) and published to a **Postgres warehouse**, with exactly-once results, late-data handling, a dead-letter queue with redrive, replay, data-quality reconciliation, a replicated 3-broker Kafka cluster, stage-level incident alerting and PII governance. A [runbook](RUNBOOK.md) covers detection, recovery and RCA for each failure.

It's the data-engineering half of a two-repo platform (below): the **Publish to Neon** workflow lands the live tables in the same warehouse the [AI assistant](https://nandan-data-ai-assistant.streamlit.app) queries.

All data is synthetic.

## Part of one data platform

This repo is one half of an end-to-end platform I designed. The streaming pipeline lands data the moment it happens; the AI assistant turns it into answers a product owner can act on.

```mermaid
flowchart LR
    APP[SaaS app<br/>Postgres OLTP] -->|CDC: Debezium| K[[Kafka / Redpanda]]
    EV[Product events] --> K
    K --> SP[Spark Structured Streaming<br/>dedup · late data · DLQ · SLA detection]
    SP --> ICE[(Iceberg lakehouse<br/>bronze → silver → gold)]
    SP --> RT[(Neon Postgres<br/>realtime.* · ops.*)]
    DBT[dbt models] --> MARTS[(Neon Postgres<br/>marts.*)]
    PDF[Policy PDFs] --> VEC[(pgvector)]
    RT & MARTS & VEC --> AI[AI assistant<br/>Text-to-SQL + RAG<br/>guardrails · evals]
    AI --> PO([Product owner:<br/>plain-English questions,<br/>answers with SQL, sources, data-trust status])
```

| Repo | Role |
|---|---|
| [saas-realtime-data-pipeline](https://github.com/SaiNandan1998/saas-realtime-data-pipeline) | **Data engineering:** CDC + event streaming → exactly-once lakehouse → warehouse, with reconciliation and monitoring |
| [enterprise-data-ai-assistant](https://github.com/SaiNandan1998/enterprise-data-ai-assistant) | **Analytics engineering + AI:** dbt marts, semantic layer, hybrid RAG + Text-to-SQL over marts **and** the live tables ([live demo](https://nandan-data-ai-assistant.streamlit.app)) |

Both use the same 50 customers, so a live SLA breach from the stream joins to the account name, segment and CSM in the marts, and the assistant answers with the matching credit policy.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        APP[SaaS app<br/>oltp_simulator] -->|INSERT/UPDATE/DELETE| PG[(Postgres OLTP<br/>wal_level=logical)]
        PROD[events_producer<br/>dupes · late · malformed] -->|keyed by account_id| K1
    end
    PG -->|logical replication<br/>pgoutput| DBZ[Debezium<br/>Kafka Connect]
    subgraph Kafka["Redpanda (Kafka API) · 3 brokers · every topic 3 replicas"]
        K1[[app.product_events<br/>3 partitions]]
        K2[[oltp.app.*<br/>CDC topics]]
        K3[[alerts.sla_breach]]
    end
    DBZ --> K2

    subgraph Spark["Spark Structured Streaming (checkpointed)"]
        Q1[events · foreachBatch<br/>parse → DLQ → dedup → MERGE<br/>recompute touched windows]
        Q2[event_rate_1min<br/>stateful window + 10-min watermark]
        Q3[cdc · foreachBatch<br/>latest-per-key → LSN-guarded MERGE<br/>SLA breach detection]
    end
    K1 --> Q1 & Q2
    K2 --> Q3
    Q3 -->|new breaches| K3

    subgraph Lake["Apache Iceberg lakehouse"]
        B[(bronze<br/>raw, immutable)] --> S[(silver<br/>events · DLQ · current state)] --> G[(gold<br/>usage windows · SLA breaches)]
    end
    Q1 & Q3 --> B
    Q2 --> G
    G & S -->|idempotent upserts| WH[(Postgres warehouse<br/>realtime.* · ops.*)]
    WH --> GF[Grafana<br/>dashboard + 5 alert rules]
    GF & Q1 & Q3 -->|alerts| SL([Slack / PagerDuty webhook])
    AF[Airflow<br/>maintenance · retention · DQ · replay<br/>DLQ redrive · erasure requests] -.-> Lake & WH
```

## What it demonstrates

| Concern | How it's handled |
|---|---|
| **Change data capture** | Debezium Postgres connector (pgoutput, `REPLICA IDENTITY FULL`, initial snapshot) streams inserts, updates and deletes from 4 tables into Kafka |
| **Exactly-once results** | Kafka offsets in Spark checkpoints, plus idempotent sinks: insert-only `MERGE` on `(topic, partition, offset)` for bronze and on `event_id` for silver, upserts for gold and the warehouse. Retried batches, restarts and full replays produce identical tables |
| **Duplicates** | The producer re-sends ~3% of events (at-least-once retries). They're removed within a batch (`row_number` by offset) and across batches (MERGE on `event_id`) |
| **Late / out-of-order events** | ~4% of events arrive 12–25 min late, beyond the 10-min watermark. The stateful `event_rate_1min` query shows watermark semantics (late rows dropped once their window is finalized). The exact path **recomputes only the windows a batch touched**, so late events still land in the correct 5-minute window |
| **Out-of-order CDC** | Changes are collapsed to the latest per primary key by **LSN**, and the `MERGE`/upsert only applies a change if its LSN ≥ the stored one. An old change arriving late can never overwrite newer state. Deletes are soft-deleted (`_is_deleted`) |
| **Bad data + DLQ** | Product events *and* CDC messages that fail validation (unparseable or truncated JSON, invalid UTF-8, unsupported `schema_version`, missing keys / LSN, unknown types or ops) go to Iceberg DLQ tables with a reason, a Kafka DLQ topic, and an `ops.dlq_records` index. After a parser fix, **`dlq_redrive`** pushes recoverable records back through the same idempotent path and marks them recovered |
| **Kafka high availability** | 3 Redpanda brokers; every topic, including Kafka Connect's offsets/configs/status, has 3 replicas; producers use `acks=all` + idempotence (Raft majority = Kafka's RF 3 / `min.insync.replicas=2`). **CI kills a broker mid-ingestion and proves zero loss**, then restarts it and waits for re-replication |
| **Alerting + incidents** | Every micro-batch step runs in a named stage; a failure writes `ops.pipeline_incidents` (query, batch, **stage**, traceback) and alerts Slack/webhook (deduplicated with a cooldown; falls back to a local file if the warehouse is the thing that's down). Grafana provisions 5 alert rules (incident, DQ failed, staleness, DLQ rate, schema drift) linked to the [runbook](RUNBOOK.md); Airflow alerts on any task failure |
| **Schema drift + volume anomalies** | New or missing upstream fields are detected per batch, recorded in `ops.schema_drift` and alerted. Event volume is scored against the last 24 h with a robust z-score (median/MAD) to catch drops to zero and retry storms |
| **Governance / PII** | `user_id` is replaced by a keyed SHA-256 hash before silver; raw payloads stay only in retention-limited bronze/DLQ (30 days). **Right-to-be-forgotten** job erases a user from bronze, silver, DLQ and aggregates, expires snapshots and audits by hash only. `governance/data_classification.yaml` classifies every column with owner and retention; CI fails if a column is unclassified or PII reaches the warehouse |
| **Medallion lakehouse** | Iceberg v2 tables with hidden partitioning (`days(event_ts)`), MERGE, snapshots/time travel; bronze is the immutable replay source |
| **Replay / backfill** | `pipeline.batch.replay` rebuilds silver, gold and the warehouse from bronze (optionally `--since`), reusing the streaming code path; CI proves it's a no-op on already-processed data |
| **Data quality** | `pipeline.batch.dq_checks` checks uniqueness and null keys, that totals match bronze→silver→gold→warehouse, **CDC reconciliation** (every source table equals its warehouse copy), and recomputes SLA breaches independently in SQL on the source |
| **Real-time business logic** | First-response SLA breaches detected from CDC (plan × priority targets); new breaches published to `alerts.sla_breach` |
| **Observability** | `StreamingQueryListener` writes every micro-batch's progress (rows, rates, duration, watermark) and batch stats (valid / dedup / DLQ) to `ops.*`; Grafana dashboard for freshness, throughput, DLQ and DQ results |
| **Operations** | Iceberg maintenance (retention, compaction, snapshot expiry, manifest rewrite); Airflow DAGs for maintenance, DQ every 15 min, replay/backfill, DLQ redrive and erasure requests, all with retries and failure alerts |
| **Testing** | Unit tests for every transform, a **local end-to-end run of the real streaming app** (file source + Parquet + Postgres), and a **CI job that runs the full Docker stack** |

## Run it

Requires Docker (about 6 GB RAM free).

```bash
make up          # Postgres, 3 Redpanda brokers, Debezium, Spark streaming app, Grafana, alert receiver
make demo        # 400 OLTP changes (-> CDC) + 5,000 product events (with dupes, late and malformed)
make dq          # data-quality + reconciliation report
make ui          # Redpanda Console on http://localhost:8080 (topics, messages, connector)
make airflow     # Airflow on http://localhost:8088
make e2e         # the full CI proof, locally
```

- **Grafana:** http://localhost:3000 (dashboard "SaaS Real-time Pipeline" + alert rules)
- **Alerts:** http://localhost:9099 lists every alert sent (stand-in for Slack; set `SLACK_WEBHOOK_URL` to use Slack)
- **Spark UI:** http://localhost:4040
- **Warehouse:** `psql postgresql://postgres:postgres@localhost:5432/warehouse`, schemas `realtime` and `ops`

Point `WAREHOUSE_URL` at a cloud Postgres (e.g. Neon) to publish there instead.

**Local tests without Docker** (needs Java 17):

```bash
pip install -e ".[dev]"
pytest -q                                                   # unit tests
TEST_WAREHOUSE_URL=postgresql://... pytest -q               # + end-to-end run of the streaming app
```

## How CI proves it works

`scripts/e2e.sh` runs on every push. It:
1. Starts a **3-broker** Kafka cluster, registers Debezium, starts the streaming app, and asserts **every topic has 3 replicas**.
2. **Kills a broker**, then generates OLTP changes and 5,000 messages (with duplicates, late and malformed events) while it's down.
3. Waits for the data-quality suite to pass with the broker still down (zero loss):
   - silver equals the unique events sent, and the DLQ equals the malformed messages sent
   - totals match across silver, gold and the warehouse; silver holds no raw user ids
   - all 4 CDC tables reconcile with the source; SLA breaches match an independent SQL recompute
4. Adds more CDC, re-checks, then **restarts the broker** and waits for re-replication.
5. Stops the stream, **replays everything from bronze**, and re-checks (nothing may change).
6. Runs retention + **Iceberg compaction**, and re-checks.
7. **Restarts from the checkpoint** and re-checks (nothing may be reprocessed or duplicated).
8. Runs a **DLQ redrive** and a **right-to-be-forgotten** erasure, and re-checks.
9. Checks Grafana provisioned its dashboard and 5 alert rules, then **changes the source schema and sends a burst of bad events**, and waits until the schema-drift and DLQ-rate alerts arrive at the webhook.

## Project layout

```
src/pipeline/
├── producers/   events_producer.py (Kafka, messy on purpose) · oltp_simulator.py (drives CDC)
├── spark/       transforms.py (pure, unit-tested) · processing.py (idempotent micro-batch logic)
│                streaming_app.py (3 queries) · lakehouse.py (Iceberg MERGE / Parquet fallback)
│                listener.py (progress → ops) · session.py
├── batch/       replay.py · dq_checks.py · maintenance.py (retention) · dlq_redrive.py · forget_user.py
└── ops/         warehouse.py (idempotent upserts, ops tables) · alerting.py (stages, incidents, alerts)
                 anomaly.py (volume) · summary.py
governance/      data_classification.yaml (every column: level, owner, retention; enforced in CI)
oltp/            source schema + publication          docker/   Spark, Airflow images, Debezium config
airflow/dags/    maintenance · DQ · replay · DLQ redrive · right-to-be-forgotten (all alert on failure)
grafana/         datasource · dashboard · alert rules + contact point
tests/           transforms · edge cases · operations · governance · local e2e
scripts/         e2e.sh (drills) · alert_receiver.py · register_connector.sh
RUNBOOK.md       detection, diagnosis, recovery, DR and the RCA template
```

## Design decisions

- **`foreachBatch` + MERGE over stateful dedup for the system of record.** `dropDuplicatesWithinWatermark` only dedups within the watermark and drops late rows. MERGE on `event_id` dedups forever, and recomputing the touched windows makes late data exact. The stateful watermark query is kept alongside to show both trade-offs.
- **Bronze is immutable and keyed by Kafka coordinates.** Any downstream table can be rebuilt from it, and replays are provably idempotent.
- **LSN-guarded upserts.** Debezium keys messages by primary key, so order per key is preserved within a partition. The LSN guard also protects against replays and manual re-ingestion.
- **Small gold tables are replaced atomically** (SLA breaches), which handles deletes and plan changes without tracking tombstones; larger tables are merged incrementally.
- **Redpanda instead of Apache Kafka** because it's light enough to run 3 brokers in CI. It speaks the Kafka protocol, so the same code runs unchanged against Apache Kafka, Amazon MSK or Confluent Cloud (where you'd set `replication.factor=3`, `min.insync.replicas=2`).
- **Alerting never depends on what failed.** Incidents go to the warehouse, or to a local file if the warehouse is down, and the webhook fires either way. Alerts are deduplicated so one outage doesn't page hundreds of times.
- **Fail loudly on data loss.** `failOnDataLoss=true`: if Kafka retention deletes data before it's read, the query stops with an error instead of silently skipping it (recovery steps in the runbook).
- **Postgres (Neon) as the serving warehouse instead of Snowflake or Databricks SQL.** The gold output is small and is read by an AI assistant that needs low-latency point queries and pgvector. Snowflake would add cost and a second system for this volume. The lakehouse layer (Spark + Iceberg) is the part that maps directly to Databricks or Snowflake-on-Iceberg at scale.

## Failure modes and how they are handled

Each row is covered by an automated test or an e2e drill. Detection and recovery steps are in [RUNBOOK.md](RUNBOOK.md).

| Scenario | What happens | Proof |
|---|---|---|
| Kafka broker crashes during ingestion | Partitions fail over (3 replicas, Raft majority); producers and Debezium keep writing; zero loss | e2e drill (broker killed, DQ passes, broker rejoins) |
| Duplicate delivery (producer retry, consumer re-read) | Bronze keeps every delivery; silver keeps each `event_id` once, even when the duplicate arrives batches later at a new offset | `test_duplicate_two_batches_later_at_new_offset_counted_once` |
| Event hours late, far past the watermark | Its old window is recomputed in gold and the warehouse; the watermarked rate query drops it once that window is finalized (deliberate low-latency trade-off) | `test_very_late_event_corrects_gold_but_not_watermarked_rate` |
| Crash after the lake write, before the warehouse write | The incident records the failing **stage**; Spark re-runs the batch; idempotent writes keep numbers exact | `test_failure_records_exact_stage_and_alerts`, `test_crash_between_lake_and_warehouse_then_retry_is_exact` |
| Warehouse down | Incident written to a local file, alert still sent; batch retried after restart | `test_warehouse_down_incident_falls_back_to_file_and_still_alerts` |
| Older CDC change arrives after a newer one | LSN guard: older versions never overwrite newer ones; a late update can't bring back a deleted row | `test_cdc_stale_change_in_later_batch_and_no_resurrection` |
| Bad CDC message (truncated JSON, no LSN, unknown op, no key, bad encoding) | Dead-lettered with a reason; the rest of the batch lands | `test_cdc_bad_messages_are_dead_lettered_with_reasons` |
| Corrupted bytes (invalid UTF-8) | Detected and dead-lettered instead of being parsed into garbled values | `test_invalid_utf8_event_goes_to_dlq` |
| New event type before the parser supports it | DLQ; after the fix, redrive recovers it once (no double count) | `test_dlq_redrive_after_parser_fix` |
| Upstream adds or drops a column | Recorded in `ops.schema_drift`, alerted once; known columns keep flowing | `test_schema_drift_detected_and_alerted_once`, e2e drill |
| Traffic drops to zero or spikes 10x | Robust z-score flags it in the DQ suite | `test_volume_anomaly_scoring`, `test_volume_check_reads_batch_log` |
| Bad deploy corrupts gold / warehouse | Rebuild from immutable bronze (`replay --since`); running it twice changes nothing | `test_backfill_rebuilds_wiped_gold_and_warehouse_from_bronze` |
| User asks to be forgotten | Erased from bronze, silver, DLQ and aggregates; a replay can't bring them back; audit by hash | `test_right_to_be_forgotten_erases_everywhere`, e2e |
| Job restart | Resumes from checkpointed Kafka offsets; nothing reprocessed or lost | `test_restart_with_checkpoint_does_not_reprocess`, e2e |

**Found by testing:**
- **Watermark:** Spark guarantees it will *keep* data newer than the watermark. An older row is dropped only once its window has been finalized and evicted from state, so a late row can still be counted while its window is open. That's why exact numbers come from the MERGE path.
- **Encoding:** Spark's binary-to-string cast keeps invalid UTF-8 bytes as they are, so corrupted payloads could parse into garbled values. Payloads are now decoded, which turns bad bytes into U+FFFD, and those records are dead-lettered.
- **Truncated JSON:** Spark partially parses a cut-off message, which gave misleading DLQ reasons. A corrupt-record column now flags it as `unparseable_json`.
- **Replication:** the broker-crash drill first stalled Debezium. Data topics failed over, but Kafka Connect's own offsets topic had been created with one replica on the crashed broker. All internal topics are now pre-created with 3 replicas, the cluster default is 3, and CI asserts every topic has 3 replicas.

## Production next steps

- **Cloud DR:** Iceberg on S3 with versioning and cross-region replication, checkpoints on S3, a REST/Glue catalog, brokers spread across availability zones. The recovery playbook is in [RUNBOOK §9](RUNBOOK.md#9-disaster-recovery).
- **Consumer-lag alert:** Kafka end offsets vs the offsets processed (from `ops.stream_progress`), in addition to the freshness alert.
- **Replication-slot guard:** `max_slot_wal_keep_size`, a slot-lag alert and a Debezium heartbeat, so a long Debezium outage can't fill the source database's disk.
- **Schema registry:** Avro/Protobuf with compatibility rules, so drift is blocked at the producer instead of being detected downstream.
- **Scale:** partition silver by event date and prune each MERGE to the dates a batch touches.
- **Alerts as an outbox:** SLA-breach alert events are best-effort today (the gold table is the system of record); an outbox would make them exactly-once.

## License

MIT
