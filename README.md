# SaaS Real-time Data Pipeline: CDC + Event Streaming → Lakehouse → Warehouse

[![CI](https://github.com/SaiNandan1998/saas-realtime-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SaiNandan1998/saas-realtime-data-pipeline/actions/workflows/ci.yml)
![Spark](https://img.shields.io/badge/Spark-Structured%20Streaming%203.5-E25A1C) ![Kafka](https://img.shields.io/badge/Kafka-Redpanda-black) ![Debezium](https://img.shields.io/badge/CDC-Debezium-91D443) ![Iceberg](https://img.shields.io/badge/Lakehouse-Apache%20Iceberg-4B8BBE) ![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

A production-style streaming pipeline for a fictional B2B SaaS company. It captures **every change in the operational Postgres database (CDC)** and a **high-volume product-usage event stream**. Both are processed with **Spark Structured Streaming** into an **Apache Iceberg** lakehouse (bronze → silver → gold) and published to a **Postgres warehouse**, with exactly-once results, late-data handling, a dead-letter queue, replay, data-quality reconciliation and monitoring.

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
    subgraph Kafka["Redpanda (Kafka API)"]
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
    WH --> GF[Grafana]
    AF[Airflow<br/>maintenance · DQ · replay] -.-> Lake & WH
```

## What it demonstrates

| Concern | How it's handled |
|---|---|
| **Change data capture** | Debezium Postgres connector (pgoutput, `REPLICA IDENTITY FULL`, initial snapshot) streams inserts, updates and deletes from 4 tables into Kafka |
| **Exactly-once results** | Kafka offsets in Spark checkpoints, plus idempotent sinks: insert-only `MERGE` on `(topic, partition, offset)` for bronze and on `event_id` for silver, upserts for gold and the warehouse. Retried batches, restarts and full replays produce identical tables |
| **Duplicates** | The producer re-sends ~3% of events (at-least-once retries). They're removed within a batch (`row_number` by offset) and across batches (MERGE on `event_id`) |
| **Late / out-of-order events** | ~4% of events arrive 12–25 min late, beyond the 10-min watermark. The stateful `event_rate_1min` query shows classic watermark semantics (late rows dropped). The exact path **recomputes only the windows a batch touched**, so late events still land in the correct 5-minute window |
| **Out-of-order CDC** | Changes are collapsed to the latest per primary key by **LSN**, and the `MERGE`/upsert only applies a change if its LSN ≥ the stored one. An old change arriving late can never overwrite newer state. Deletes are soft-deleted (`_is_deleted`) |
| **Bad data** | Schema validation routes unparseable JSON, unsupported `schema_version`, missing keys, bad timestamps and unknown event types to a **dead-letter table**, each with a reason |
| **Medallion lakehouse** | Iceberg v2 tables with hidden partitioning (`days(event_ts)`), MERGE, snapshots/time travel; bronze is the immutable replay source |
| **Replay / backfill** | `pipeline.batch.replay` rebuilds silver, gold and the warehouse from bronze (optionally `--since`), reusing the streaming code path; CI proves it's a no-op on already-processed data |
| **Data quality** | `pipeline.batch.dq_checks` checks uniqueness and null keys, that totals match bronze→silver→gold→warehouse, **CDC reconciliation** (every source table equals its warehouse copy), and recomputes SLA breaches independently in SQL on the source |
| **Real-time business logic** | First-response SLA breaches detected from CDC (plan × priority targets); new breaches published to `alerts.sla_breach` |
| **Observability** | `StreamingQueryListener` writes every micro-batch's progress (rows, rates, duration, watermark) and batch stats (valid / dedup / DLQ) to `ops.*`; Grafana dashboard for freshness, throughput, DLQ and DQ results |
| **Operations** | Iceberg maintenance (compaction, snapshot expiry, manifest rewrite); Airflow DAGs for maintenance, DQ every 15 min and on-demand replay |
| **Testing** | Unit tests for every transform, a **local end-to-end run of the real streaming app** (file source + Parquet + Postgres), and a **CI job that runs the full Docker stack** |

## Run it

Requires Docker (about 6 GB RAM free).

```bash
make up          # Postgres, Redpanda, Debezium, Spark streaming app, Grafana; registers the CDC connector
make demo        # 400 OLTP changes (-> CDC) + 5,000 product events (with dupes, late and malformed)
make dq          # data-quality + reconciliation report
make ui          # Redpanda Console on http://localhost:8080 (topics, messages, connector)
make airflow     # Airflow on http://localhost:8088
make e2e         # the full CI proof, locally
```

- **Grafana:** http://localhost:3000 (dashboard "SaaS Real-time Pipeline")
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
1. Starts the whole stack, registers Debezium, and starts the streaming app.
2. Generates OLTP changes and 5,000 messages (with duplicates, late and malformed events).
3. Waits for the data-quality suite to pass:
   - silver equals the unique events sent, and the DLQ equals the malformed messages sent
   - totals match across silver, gold and the warehouse
   - all 4 CDC tables reconcile with the source
   - SLA breaches match an independent SQL recompute
4. Adds more CDC while running and re-checks.
5. Stops the stream, **replays everything from bronze**, and re-checks (nothing may change).
6. Runs **Iceberg compaction**, and re-checks.
7. **Restarts from the checkpoint** and re-checks (nothing may be reprocessed or duplicated).
8. Verifies the Grafana dashboard is provisioned.

## Project layout

```
src/pipeline/
├── producers/   events_producer.py (Kafka, messy on purpose) · oltp_simulator.py (drives CDC)
├── spark/       transforms.py (pure, unit-tested) · processing.py (idempotent micro-batch logic)
│                streaming_app.py (3 queries) · lakehouse.py (Iceberg MERGE / Parquet fallback)
│                listener.py (progress → ops) · session.py
├── batch/       replay.py · dq_checks.py · maintenance.py
└── ops/         warehouse.py (idempotent upserts, ops tables)
oltp/            source schema + publication          docker/   Spark, Airflow images, Debezium config
airflow/dags/    maintenance · data quality · replay  grafana/  datasource + dashboard
tests/           transforms, edge cases, local e2e     scripts/  e2e.sh, register_connector.sh
```

## Design decisions

- **`foreachBatch` + MERGE over stateful dedup for the system of record.** `dropDuplicatesWithinWatermark` only dedups within the watermark and drops late rows. MERGE on `event_id` dedups forever, and recomputing the touched windows makes late data exact. The stateful watermark query is kept alongside to show both trade-offs.
- **Bronze is immutable and keyed by Kafka coordinates.** Any downstream table can be rebuilt from it, and replays are provably idempotent.
- **LSN-guarded upserts.** Debezium keys messages by primary key, so order per key is preserved within a partition. The LSN guard also protects against replays and manual re-ingestion.
- **Small gold tables are replaced atomically** (SLA breaches), which handles deletes and plan changes without tracking tombstones; larger tables are merged incrementally.
- **Redpanda instead of Apache Kafka** for a light single-container broker. It speaks the Kafka protocol, so the same code runs unchanged against Apache Kafka, Amazon MSK or Confluent Cloud.
- **Postgres (Neon) as the serving warehouse instead of Snowflake or Databricks SQL.** The gold output is small and is read by an AI assistant that needs low-latency point queries and pgvector. Snowflake would add cost and a second system for this volume. The lakehouse layer (Spark + Iceberg) is the part that maps directly to Databricks or Snowflake-on-Iceberg at scale.

## Failure modes and how they are handled

Each row is covered by an automated test (`tests/test_edge_cases.py`, `tests/test_pipeline_local.py`, `scripts/e2e.sh`).

| Scenario | What happens | Proof |
|---|---|---|
| Duplicate delivery (producer retry, consumer re-read) | Bronze keeps every delivery; silver keeps each `event_id` once, even when the duplicate arrives batches later at a new offset | `test_duplicate_two_batches_later_at_new_offset_counted_once` |
| Event hours late, far past the watermark | Its old window is recomputed in gold and the warehouse. The watermarked rate query drops it once that window is finalized (deliberate low-latency trade-off) | `test_very_late_event_corrects_gold_but_not_watermarked_rate` |
| Crash after the lake write, before the warehouse write | Spark re-runs the uncommitted batch; every write is idempotent, so final numbers are exact | `test_crash_between_lake_and_warehouse_then_retry_is_exact` |
| Older CDC change arrives after a newer one | LSN guard: older versions never overwrite newer ones; a late update can't bring back a deleted row | `test_cdc_stale_change_in_later_batch_and_no_resurrection` |
| Bad deploy corrupts gold / warehouse | Rebuild from immutable bronze (`replay.py --since`); running it twice changes nothing | `test_backfill_rebuilds_wiped_gold_and_warehouse_from_bronze` |
| Malformed or wrong-schema event | Routed to the DLQ with a reason; the stream keeps going | `test_parse_routes_bad_records_to_dlq_with_reason` |
| Job restart | Resumes from checkpointed Kafka offsets; nothing reprocessed or lost | `test_restart_with_checkpoint_does_not_reprocess`, e2e step 7 |

**Watermark nuance (found by testing):** Spark guarantees it will *keep* data newer than the watermark. An older row is dropped only once its window has been finalized and evicted from state, so a late row can still be counted if its window is open. This is why the exact numbers come from the MERGE path, not the watermarked query.

## Known gaps (what I would add for production)

- **Disaster recovery.** Local Docker runs one Redpanda broker (replication factor 1) and keeps the lakehouse and checkpoints on one volume. In production: replication factor 3 across AZs with `min.insync.replicas=2`; Iceberg on S3 with versioning and cross-region replication; checkpoints on S3; a REST/Glue catalog. The warehouse relies on Neon's point-in-time restore. Bronze in object storage is the recovery source: lose everything downstream and replay.
- **Silent loss if Kafka retention expires before consumption.** The reader uses `failOnDataLoss=false` so local resets don't fail; production should set it to `true` and alert on consumer lag.
- **Replication slot growth.** If Debezium is down, Postgres keeps WAL for the slot and its disk can fill. Production: `max_slot_wal_keep_size`, a slot-lag alert, and a Debezium heartbeat.
- **CDC schema changes.** New source columns are ignored until added to `CDC_TABLES`; production would use a schema registry (Avro/Protobuf) with compatibility rules.
- **Scale.** Each batch merges against the whole silver table and recomputes windows by account. At high volume: partition silver by event date and prune the MERGE to the dates a batch touches.
- **Alerts are best-effort.** If the alert publish fails it is logged and skipped; the gold table stays the system of record. An outbox pattern would make alerts exactly-once.

## License

MIT
