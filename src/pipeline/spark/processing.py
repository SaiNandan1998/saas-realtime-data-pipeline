"""Micro-batch processing, shared by the streaming job and the batch replay / backfill / redrive jobs.

Every step is idempotent, so a batch that is retried after a crash (Spark re-runs the last
uncommitted batch from its checkpoint), or a full replay from bronze, produces exactly the same
tables. That is how exactly-once *results* are achieved on top of at-least-once delivery:

    bronze      insert-only MERGE on (topic, partition, offset)
    silver      insert-only MERGE on event_id                      (dedup across batches)
    DLQ         insert-only MERGE on (topic, partition, offset)    (events and CDC)
    gold        recompute only the windows a batch touched, then upsert by (account_id, window_start)
    CDC current upsert by primary key, guarded by LSN                (out-of-order and replay safe)
    warehouse   INSERT ... ON CONFLICT DO UPDATE (with the same LSN guard)

Each step runs inside a named stage. If one fails, ops.pipeline_incidents records the query, batch and
stage with the traceback, an alert goes out, and the exception stops the query so it restarts from
its checkpoint.
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.config import Config
from pipeline.ops.alerting import StageTracker
from pipeline.ops.warehouse import Warehouse
from pipeline.spark import transforms as tr
from pipeline.spark.lakehouse import Lakehouse

OFFSET_KEYS = ["kafka_topic", "kafka_partition", "kafka_offset"]
USAGE_COLS = [
    "account_id",
    "window_start",
    "window_end",
    "events",
    "active_users",
    "api_calls",
    "logins",
    "exports",
    "last_event_ts",
    "computed_at",
]


def _rows(df: DataFrame, cols: list[str]) -> list[list]:
    return [list(r) for r in df.select(*cols).collect()]


def publish_topic(df: DataFrame, topic: str, cfg: Config, key_col: str | None = None) -> None:
    """Best-effort copy to a Kafka topic (DLQ, alerts) so other teams can subscribe. The lake table is
    the system of record, so a failed publish is logged, not fatal."""
    if not topic or not cfg.kafka_bootstrap or not df.take(1):
        return
    try:
        key = F.col(key_col).cast("string") if key_col else F.lit(None).cast("string")
        (
            df.select(key.alias("key"), F.to_json(F.struct("*")).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
            .option("topic", topic)
            .save()
        )
    except Exception as e:
        print(f"[publish] {topic} skipped: {e}")


def record_dlq(wh: Warehouse | None, dlq: DataFrame, source: str) -> None:
    """Index DLQ records in the warehouse for triage (reason, position) without the raw payload,
    which may contain personal data and stays in the restricted lake table."""
    if wh is None:
        return
    cols = ["kafka_topic", "kafka_partition", "kafka_offset", "table_name", "dlq_reason", "ingest_ts"]
    d = dlq if "table_name" in dlq.columns else dlq.withColumn("table_name", F.lit("product_events"))
    rows = [[*r[:3], source, *r[3:]] for r in _rows(d, cols)]
    wh.upsert(
        "ops.dlq_records",
        ["kafka_topic", "kafka_partition", "kafka_offset", "source", "table_name", "dlq_reason", "ingest_ts"],
        rows,
        OFFSET_KEYS,
    )


def check_schema_drift(
    wh: Warehouse | None, bronze: DataFrame, table: str, expected: list[str], path: str = "$"
) -> list[tuple]:
    """Additive drift (a new upstream column) doesn't break the job, it would just be silently dropped,
    so it is surfaced instead: recorded in ops.schema_drift and alerted once per column."""
    try:
        drift = [(r.column, r.change) for r in tr.schema_drift(bronze, expected, path).collect()]
    except Exception as e:
        print(f"[drift] check skipped: {e}")
        return []
    if drift and wh is not None:
        from pipeline.ops.alerting import send_alert

        try:
            wh.execute(
                "INSERT INTO ops.schema_drift (table_name, column_name, change) SELECT %s, c, ch "
                "FROM unnest(%s::text[], %s::text[]) AS t(c, ch) ON CONFLICT (table_name, column_name, change) "
                "DO UPDATE SET last_seen = now()",
                [table, [c for c, _ in drift], [ch for _, ch in drift]],
            )
        except Exception as e:
            print(f"[drift] could not record: {e}")
        for column, change in drift:
            send_alert(
                f"Schema drift in {table}: column '{column}' {change}",
                "added = upstream sends a field this pipeline ignores (add it to the schema or accept the drop); "
                "missing = an expected field stopped arriving (values will be null).",
                severity="warning",
                source="schema_drift",
                wh=wh,
                dedup_key=f"drift:{table}:{column}:{change}",
            )
    return drift


class EventsProcessor:
    """product_events topic -> bronze -> silver (+DLQ) -> gold usage windows -> warehouse."""

    def __init__(self, lake: Lakehouse, wh: Warehouse | None, cfg: Config):
        self.lake, self.wh, self.cfg = lake, wh, cfg

    def tracker(self, query: str, batch_id: int) -> StageTracker:
        return StageTracker(self.wh, query, batch_id, self.cfg.incident_log_path)

    def recompute_windows(self, keys: DataFrame, t: StageTracker | None = None) -> DataFrame:
        """Rebuild the given (account_id, window_start) usage windows from silver, in the lake and the
        warehouse. Windows with no events left (after an erasure) are deleted. Returns the new rows."""
        t = t or self.tracker("recompute", -1)
        keys = keys.select("account_id", "window_start").distinct().localCheckpoint()
        with t.stage("gold_recompute"):
            silver = self.lake.read("silver", "product_events")
            touched = (
                silver.join(F.broadcast(keys), ["account_id"])
                .where(F.window("event_ts", self.cfg.window).start == F.col("window_start"))
                .drop("window_start")
            )
            gold = tr.usage_windows(touched, self.cfg.window).localCheckpoint()
            emptied = keys.join(gold.select("account_id", "window_start"), ["account_id", "window_start"], "left_anti")
            emptied = emptied.localCheckpoint()
            self.lake.upsert(gold, "gold", "account_usage_5min", ["account_id", "window_start"])
            self.lake.delete_keys(emptied, "gold", "account_usage_5min", ["account_id", "window_start"])
        if self.wh:
            with t.stage("warehouse_publish"):
                self.wh.upsert(
                    "realtime.account_usage_5min", USAGE_COLS, _rows(gold, USAGE_COLS), ["account_id", "window_start"]
                )
                self.wh.delete_keys(
                    "realtime.account_usage_5min",
                    ["account_id", "window_start"],
                    _rows(emptied, ["account_id", "window_start"]),
                )
        self.last_emptied = emptied.count()
        return gold

    def process_bronze(self, bronze: DataFrame, batch_id: int, query: str = "events") -> dict:
        t0 = time.time()
        t = self.tracker(query, batch_id)
        with t.stage("parse_validate"):
            bronze = bronze.persist()
            n_in = bronze.count()
            if n_in == 0:
                bronze.unpersist()
                return {"rows_in": 0}
            check_schema_drift(self.wh, bronze, "product_events", tr.EVENT_SCHEMA.fieldNames())
            valid, dlq = tr.parse_events(bronze, self.cfg.pii_hash_key)
            valid = tr.dedup_events(valid).persist()
            dlq = dlq.persist()
            n_valid, n_dlq = valid.count(), dlq.count()

        if n_dlq:
            with t.stage("dlq_write"):
                self.lake.insert_new(dlq, "silver", "product_events_dlq", OFFSET_KEYS)
                record_dlq(self.wh, dlq, "events")
                publish_topic(dlq, self.cfg.dlq_topic, self.cfg, "kafka_offset")

        with t.stage("silver_merge"):
            exists = self.lake.exists("silver", "product_events")
            before = self.lake.read("silver", "product_events").count() if exists else 0
            self.lake.insert_new(valid, "silver", "product_events", ["event_id"])
            n_new = self.lake.read("silver", "product_events").count() - before

        # gold: recompute every window this batch touched (late events correct their old window)
        self.recompute_windows(tr.affected_window_keys(valid, self.cfg.window), t)
        if self.wh:
            with t.stage("ops_log"):
                self.wh.log_batch(
                    query,
                    batch_id,
                    rows_in=n_in,
                    rows_valid=n_valid,
                    rows_dlq=n_dlq,
                    rows_new=n_new,
                    duration_ms=int((time.time() - t0) * 1000),
                )
        for d in (bronze, valid, dlq):
            d.unpersist()
        return {"rows_in": n_in, "rows_valid": n_valid, "rows_dlq": n_dlq, "rows_new": n_new}

    def foreach_batch(self, raw: DataFrame, batch_id: int) -> None:
        bronze = tr.to_bronze(raw)
        with self.tracker("events", batch_id).stage("bronze_write"):
            self.lake.insert_new(bronze, "bronze", "product_events_raw", OFFSET_KEYS)
        stats = self.process_bronze(bronze, batch_id)
        print(f"[events] batch={batch_id} {stats}")


class CDCProcessor:
    """Debezium topics -> bronze change log -> silver current-state tables (+DLQ) -> SLA breaches -> warehouse."""

    def __init__(self, lake: Lakehouse, wh: Warehouse | None, cfg: Config):
        self.lake, self.wh, self.cfg = lake, wh, cfg

    def _table_of(self, topic: str) -> str:
        return topic.rsplit(".", 1)[-1]

    def process_bronze(self, bronze: DataFrame, batch_id: int, query: str = "cdc") -> dict:
        t0 = time.time()
        t = StageTracker(self.wh, query, batch_id, self.cfg.incident_log_path)
        bronze = bronze.persist()
        topics = [r[0] for r in bronze.select("kafka_topic").distinct().collect()]
        stats: dict[str, int] = {}
        n_dlq = 0
        for topic in topics:
            table = self._table_of(topic)
            if table not in tr.CDC_TABLES:
                continue
            key = tr.CDC_TABLES[table]["key"]
            with t.stage(f"parse_validate:{table}"):
                part = bronze.where(F.col("kafka_topic") == topic)
                fields = [c for c, _ in tr.CDC_TABLES[table]["fields"]]
                check_schema_drift(self.wh, part, table, fields, "$.after")
                changes, dlq = tr.split_cdc(part, table)
                dlq = dlq.persist()
                n = dlq.count()
            if n:
                n_dlq += n
                with t.stage(f"dlq_write:{table}"):
                    self.lake.insert_new(dlq, "silver", "cdc_dlq", OFFSET_KEYS)
                    record_dlq(self.wh, dlq, "cdc")
                    publish_topic(dlq, self.cfg.cdc_dlq_topic, self.cfg, "kafka_offset")
            dlq.unpersist()
            with t.stage(f"silver_upsert:{table}"):
                latest = tr.latest_per_key(changes, key).drop("kafka_partition", "kafka_offset").persist()
                self.lake.upsert(latest, "silver", f"{table}_current", [key], version_col="_lsn")
            if self.wh:
                with t.stage(f"warehouse_publish:{table}"):
                    cols = [c for c, _ in tr.CDC_TABLES[table]["fields"]] + ["_op", "_is_deleted", "_lsn", "_source_ts"]
                    self.wh.upsert(f"realtime.{table}_current", cols, _rows(latest, cols), [key], version_col="_lsn")
            stats[table] = latest.count()
            latest.unpersist()

        if (
            {"support_tickets", "subscriptions"} & set(stats)
            and self.lake.exists("silver", "support_tickets_current")
            and self.lake.exists("silver", "subscriptions_current")
        ):
            with t.stage("sla_breaches"):
                stats["sla_breaches"] = self.refresh_sla_breaches()
        if self.wh:
            with t.stage("ops_log"):
                self.wh.log_batch(
                    query,
                    batch_id,
                    rows_in=bronze.count(),
                    rows_valid=sum(v for k, v in stats.items() if k != "sla_breaches"),
                    rows_dlq=n_dlq,
                    rows_new=stats.get("sla_breaches", 0),
                    duration_ms=int((time.time() - t0) * 1000),
                )
        bronze.unpersist()
        if n_dlq:
            stats["dlq"] = n_dlq
        return stats

    def refresh_sla_breaches(self) -> int:
        """Recompute breaches from current state (small table). A plan change or a deleted ticket is
        reflected immediately; newly detected breaches are also published as alert events."""
        breaches = tr.sla_breaches(
            self.lake.read("silver", "support_tickets_current"), self.lake.read("silver", "subscriptions_current")
        ).localCheckpoint()
        known = (
            self.lake.read("gold", "sla_breaches").select("ticket_id")
            if self.lake.exists("gold", "sla_breaches")
            else None
        )
        new = breaches if known is None else breaches.join(known, "ticket_id", "left_anti")
        self.lake.replace(breaches, "gold", "sla_breaches")
        if self.wh:
            cols = [
                "ticket_id",
                "account_id",
                "plan_name",
                "priority",
                "created_at",
                "first_response_at",
                "response_minutes",
                "target_minutes",
                "minutes_over",
                "detected_at",
            ]
            self.wh.replace("realtime.sla_breaches", cols, _rows(breaches, cols))
        publish_topic(new, self.cfg.alerts_topic, self.cfg, "ticket_id")
        return breaches.count()

    def foreach_batch(self, raw: DataFrame, batch_id: int) -> None:
        bronze = tr.to_bronze(raw)
        with StageTracker(self.wh, "cdc", batch_id, self.cfg.incident_log_path).stage("bronze_write"):
            self.lake.insert_new(bronze, "bronze", "cdc_raw", OFFSET_KEYS)
        stats = self.process_bronze(bronze, batch_id)
        print(f"[cdc] batch={batch_id} {stats}")
