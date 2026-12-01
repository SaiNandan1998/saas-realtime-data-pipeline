# Runbook: SaaS real-time data pipeline

How to detect, locate, recover from and write up a failure. Every Grafana alert links to its section here.

**Where to look first**

| Question | Where |
|---|---|
| Is anything broken right now? | Grafana → *Data Platform* dashboard + alert list; Slack / `alert-receiver` (`curl localhost:9099`) |
| Which step failed? | `ops.pipeline_incidents` (query, batch, **stage**, error, traceback) |
| What did each batch do? | `ops.batch_log` (rows in / valid / DLQ / new, duration) and `ops.stream_progress` (rate, watermark) |
| Is the data right? | `ops.dq_results` (latest run), `python -m pipeline.batch.dq_checks` |
| Kafka | `rpk cluster health`, `rpk topic describe -p <topic>`, Redpanda Console (`--profile ui`) |
| CDC | `curl localhost:8083/connectors/saas-oltp/status`; `SELECT * FROM pg_replication_slots` on the source |
| Spark | `docker compose logs spark`, Spark UI `:4040` |

Stages recorded in incidents, in processing order:
`bronze_write → parse_validate → dlq_write → silver_merge → gold_recompute → warehouse_publish → ops_log`
(CDC: `bronze_write → parse_validate:<table> → dlq_write:<table> → silver_upsert:<table> → warehouse_publish:<table> → sla_breaches → ops_log`).
Everything before the failing stage is already durable and idempotent, so a retry repeats it harmlessly.

---

## 1. A stage failed (pipeline incident)

**Alert:** *Pipeline stage failure* (critical), plus *Streaming query terminated with an error*.

1. Read the incident: `SELECT query, batch_id, stage, error_class, error_message, occurred_at FROM ops.pipeline_incidents ORDER BY occurred_at DESC LIMIT 5;`
   If the warehouse itself was down, the incident is in `/data/incidents/pipeline_incidents.jsonl` instead.
2. Classify by stage and error:
   - `warehouse_publish` + connection/timeout → warehouse outage. Nothing to fix in the pipeline: the container restarts (`restart: on-failure`) and re-runs the batch from the checkpoint once Postgres is back.
   - `parse_validate` / `silver_merge` / `gold_recompute` + `AnalysisException` → code or schema bug (often after a deploy). Go to step 3.
   - `bronze_write` + Kafka errors → see §6 (broker) or §7 (data loss).
3. Fix, deploy, restart: `docker compose up -d --build spark`. The stream resumes from the last committed offsets.
4. If bad rows were already written (a logic bug, not a crash): rebuild from bronze (§8).
5. Verify: `python -m pipeline.batch.dq_checks` must pass. Then write the RCA (template below).

## 2. Data quality failed

**Alert:** *Data quality checks failing* (critical). Airflow's `data_quality` DAG also fails and alerts.

The failing check tells you the layer:

| Failing check | Layer | Likely cause | Fix |
|---|---|---|---|
| `silver_event_id_unique` | dedup | MERGE key changed / bypassed | fix code, replay events (§8) |
| `gold_total_equals_silver` | aggregation | window recompute bug | fix, replay events |
| `warehouse_total_equals_silver` | publishing | publish failed mid-way, manual edits | replay events (idempotent upserts restore it) |
| `cdc_reconciled_<table>` | CDC | connector stopped, slot dropped, LSN guard bug | §5, then replay cdc |
| `sla_breaches_match_source` | gold CDC | SLA rule drift vs source | compare `SLA_TARGET_MINUTES` with policy |
| `silver_has_no_raw_user_id` | governance | pseudonymization skipped | **treat as a privacy incident**: fix, replay, run erasure retention |
| `event_volume_within_normal_range` | ingestion | producer outage (drop) or retry storm / bot (spike) | check producer deploys, DLQ, source app |

## 3. Data is stale

**Alert:** *Data freshness over 15 minutes* (warning). The AI assistant's "Data trust" panel shows the same thing.

Walk the path from the source and stop at the first broken hop:
1. Producer: are topic offsets growing? `rpk topic describe -p app.product_events` (high watermark).
2. Kafka healthy? `rpk cluster health` (see §6).
3. Spark running and making progress? `docker compose ps spark`; latest row in `ops.stream_progress` per query.
4. Batches slow? `ops.batch_log.duration_ms` vs the 10 s trigger. Persistent "falling behind" → scale out, raise `maxOffsetsPerTrigger`, or compact small files (`lakehouse_maintenance`).
5. Publishing: compare the lake's `gold.account_usage_5min` with `realtime.account_usage_5min`.

## 4. DLQ spike

**Alert:** *Dead-letter rate above 5%* (warning).

1. Which reasons? `SELECT dlq_reason, count(*) FROM ops.dlq_records WHERE status='open' AND ingest_ts > now() - interval '1 hour' GROUP BY 1;`
2. Read samples (restricted, may contain personal data): `silver.product_events_dlq` / `silver.cdc_dlq` in the lake.
3. Decide:
   - Producer bug (`unparseable_json`, `invalid_encoding`, `missing_*`) → fix upstream; those records stay in the DLQ until retention.
   - New legitimate value (`unknown_event_type`, `unsupported_schema_version`) → extend the parser, deploy, then redrive: Airflow `dlq_redrive` (dry run → redrive → DQ). Redrive is idempotent; recovered records are marked `recovered` in `ops.dlq_records`.

## 5. Schema drift

**Alert:** *Upstream schema drift* (warning), also sent by the pipeline itself on first sight.

- `added`: the source has a new column the pipeline ignores. Nothing is broken; decide whether to add it to `CDC_TABLES` / `EVENT_SCHEMA` (+ warehouse DDL + `governance/data_classification.yaml`, which CI enforces), deploy, then replay from bronze to backfill it.
- `missing`: an expected column stopped arriving; values will be null. Confirm with the source team before it breaks reports.
- A renamed or retyped column shows as one `added` + one `missing`.

## 6. Kafka broker down

**Symptoms:** `rpk cluster health` shows a down node / under-replicated partitions; client logs show `UnknownHostException` or disconnects for one broker.

All topics, including Kafka Connect's internal ones, have 3 replicas. Writes use `acks=all`, which Redpanda's Raft satisfies with 2 of 3, so **losing one broker loses no data and stops nothing** (proved by the e2e broker-crash drill).
1. Confirm the other two are healthy and every partition has a leader: `rpk topic describe -p <topic>`.
2. Restart or replace the broker; it rejoins and catches up. Wait until `rpk cluster health` shows `Healthy: true` and 0 under-replicated partitions.
3. Losing **two** brokers stops writes (no majority). Restore one broker; nothing acknowledged is lost.
4. Lost the whole cluster (disaster): see §9.

## 7. Kafka retention ran out before we read the data

The streaming reader runs with `failOnDataLoss=true`: the query **stops with an error** instead of silently skipping data.
1. Find the gap: the error names the topic-partition and the missing offset range.
2. CDC data: recover from the source of truth by re-snapshotting the affected tables (re-register the connector with `snapshot.mode=initial` on a new slot; in production, configure a Debezium signal table for incremental snapshots). The LSN guard makes re-applying existing rows safe.
3. Product events: if the producer keeps an outbox, replay it; otherwise the gap is permanent. Record it in the RCA.
4. Restart the stream. Only to skip the gap deliberately, start once with `FAIL_ON_DATA_LOSS=false`, then set it back.

## 8. Backfill / replay (bad deploy, logic bug, new column)

Bronze holds every raw record (retention: `BRONZE_RETENTION_DAYS`, 30 days by default), and every write is idempotent.
1. Fix and deploy the code.
2. Stop the stream (`docker compose stop spark`) if the rebuilt tables are also written by it.
3. Airflow `replay_backfill` with `since = <when the bad deploy went out>` (or `python -m pipeline.batch.replay --what events --since 2026-11-30T00:00:00`). It finishes with the DQ suite.
4. Iceberg alternative for a single bad table: `CALL lake.system.rollback_to_snapshot('<table>', <snapshot_id>)` using `SELECT * FROM lake.<table>.snapshots`.
5. Start the stream.

Limit: you can replay only as far back as bronze retention. Older history comes from the warehouse backups (Neon point-in-time restore).

## 9. Disaster recovery

| Failure | Recovery | Data loss (RPO) |
|---|---|---|
| 1 Kafka broker | automatic (3 replicas, Raft majority) | none |
| Kafka cluster lost | new cluster; Debezium re-snapshot rebuilds CDC topics from Postgres; stream restarts from bronze + snapshot | product events not yet in bronze (≈ one trigger, 10 s) unless the producer has an outbox |
| Spark checkpoint lost/corrupt | delete it, restart from `earliest`; MERGEs skip what's already in bronze/silver | none (within Kafka retention) |
| Lakehouse volume lost | production: S3 with versioning + cross-region replication; restore and restart | none |
| Warehouse lost | Neon point-in-time restore, then `replay` to refill the gap | none |
| Debezium slot dropped | recreate connector with `snapshot.mode=initial`; LSN guard dedups | none |
| Source DB disk filling (slot lag while Debezium is down) | bring Debezium back; production also sets `max_slot_wal_keep_size` + a slot-lag alert | none, unless the slot is invalidated (→ re-snapshot) |

## 10. Privacy: right-to-be-forgotten request

Airflow `right_to_be_forgotten` with `user_id` and `request_id` (or `python -m pipeline.batch.forget_user --user-id ... --request-id DSR-...`).
It deletes the user from bronze, silver and the DLQ, recomputes or removes their usage windows, expires Iceberg snapshots so the data is physically gone, and writes an audit row with the **hash only** to `ops.erasure_log`. Kafka keeps raw events up to topic retention (7 days); that must stay inside the legal deadline. Run it in a maintenance window (stop the stream) because it rewrites tables the stream also writes.

---

## RCA template (blameless)

```
Title:            <what users saw, e.g. "Live SLA data 47 min stale">
Severity / dates: SEV-2 · detected 2026-11-30 14:05 UTC · resolved 14:52 UTC
Detection:        which alert fired (or how we found out, and why no alert did)
Impact:           which tables/dashboards, which time range, wrong vs late data, who was affected
Timeline (UTC):   detection → triage → mitigation → resolution, with the commands run
Root cause:       5 whys down to the system cause (not "person X made a mistake")
Where it failed:  stage from ops.pipeline_incidents, batch ids, first bad batch
Recovery:         restart / replay since <ts> / redrive / rollback; DQ evidence that it's fixed
What went well / what didn't
Action items:     owner · due date · each one prevents, detects sooner, or speeds recovery
                  (e.g. new DQ check, alert threshold, test that reproduces the bug)
```

Every RCA should add at least one automated test or check that would have caught the issue earlier. The drills in `scripts/e2e.sh` and the scenarios in `tests/test_edge_cases.py` / `tests/test_operations.py` started that way.
