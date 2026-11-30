"""Micro-batch processing, shared by the streaming job and the batch replay/backfill job.

Every step is idempotent, so a batch that is retried after a crash (Spark re-runs the last
uncommitted batch from its checkpoint), or a full replay from bronze, produces exactly the same
tables. That is how exactly-once *results* are achieved on top of at-least-once delivery:

    bronze      insert-only MERGE on (topic, partition, offset)
    silver      insert-only MERGE on event_id                      (dedup across batches)
    DLQ         insert-only MERGE on (topic, partition, offset)
    gold        recompute only the windows a batch touched, then upsert by (account_id, window_start)
    CDC current upsert by primary key, guarded by LSN                (out-of-order and replay safe)
    warehouse   INSERT ... ON CONFLICT DO UPDATE (with the same LSN guard)
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.config import Config
from pipeline.ops.warehouse import Warehouse
from pipeline.spark import transforms as tr
from pipeline.spark.lakehouse import Lakehouse

OFFSET_KEYS = ["kafka_topic", "kafka_partition", "kafka_offset"]


def _rows(df: DataFrame, cols: list[str]) -> list[list]:
    return [list(r) for r in df.select(*cols).collect()]


class EventsProcessor:
    """product_events topic -> bronze -> silver (+DLQ) -> gold usage windows -> warehouse."""

    def __init__(self, lake: Lakehouse, wh: Warehouse | None, cfg: Config):
        self.lake, self.wh, self.cfg = lake, wh, cfg

    def process_bronze(self, bronze: DataFrame, batch_id: int, query: str = "events") -> dict:
        t0 = time.time()
        bronze = bronze.persist()
        n_in = bronze.count()
        if n_in == 0:
            bronze.unpersist()
            return {"rows_in": 0}
        valid, dlq = tr.parse_events(bronze)
        valid = tr.dedup_events(valid).persist()
        n_valid, n_dlq = valid.count(), dlq.count()

        if n_dlq:
            self.lake.insert_new(dlq, "silver", "product_events_dlq", OFFSET_KEYS)

        before = (
            self.lake.read("silver", "product_events").count() if self.lake.exists("silver", "product_events") else 0
        )
        self.lake.insert_new(valid, "silver", "product_events", ["event_id"])
        n_new = self.lake.read("silver", "product_events").count() - before

        # gold: recompute every window this batch touched (late events correct their old window)
        keys = tr.affected_window_keys(valid, self.cfg.window)
        silver = self.lake.read("silver", "product_events")
        touched = (
            silver.join(F.broadcast(keys), ["account_id"])
            .where(F.window("event_ts", self.cfg.window).start == F.col("window_start"))
            .drop("window_start")
        )
        gold = tr.usage_windows(touched, self.cfg.window).persist()
        self.lake.upsert(gold, "gold", "account_usage_5min", ["account_id", "window_start"])
        if self.wh:
            cols = [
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
            self.wh.upsert("realtime.account_usage_5min", cols, _rows(gold, cols), ["account_id", "window_start"])
            self.wh.log_batch(
                query,
                batch_id,
                rows_in=n_in,
                rows_valid=n_valid,
                rows_dlq=n_dlq,
                rows_new=n_new,
                duration_ms=int((time.time() - t0) * 1000),
            )
        for d in (bronze, valid, gold):
            d.unpersist()
        return {"rows_in": n_in, "rows_valid": n_valid, "rows_dlq": n_dlq, "rows_new": n_new}

    def foreach_batch(self, raw: DataFrame, batch_id: int) -> None:
        bronze = tr.to_bronze(raw)
        self.lake.insert_new(bronze, "bronze", "product_events_raw", OFFSET_KEYS)
        stats = self.process_bronze(bronze, batch_id)
        print(f"[events] batch={batch_id} {stats}")


class CDCProcessor:
    """Debezium topics -> bronze change log -> silver current-state tables -> SLA breaches -> warehouse."""

    def __init__(self, lake: Lakehouse, wh: Warehouse | None, cfg: Config):
        self.lake, self.wh, self.cfg = lake, wh, cfg

    def _table_of(self, topic: str) -> str:
        return topic.rsplit(".", 1)[-1]

    def process_bronze(self, bronze: DataFrame, batch_id: int, query: str = "cdc") -> dict:
        t0 = time.time()
        bronze = bronze.persist()
        topics = [r[0] for r in bronze.select("kafka_topic").distinct().collect()]
        stats: dict[str, int] = {}
        for topic in topics:
            table = self._table_of(topic)
            if table not in tr.CDC_TABLES:
                continue
            key = tr.CDC_TABLES[table]["key"]
            changes = tr.parse_cdc(bronze.where(F.col("kafka_topic") == topic), table)
            latest = tr.latest_per_key(changes, key).drop("kafka_partition", "kafka_offset").persist()
            self.lake.upsert(latest, "silver", f"{table}_current", [key], version_col="_lsn")
            if self.wh:
                cols = [c for c, _ in tr.CDC_TABLES[table]["fields"]] + ["_op", "_is_deleted", "_lsn", "_source_ts"]
                self.wh.upsert(f"realtime.{table}_current", cols, _rows(latest, cols), [key], version_col="_lsn")
            stats[table] = latest.count()
            latest.unpersist()

        if (
            {"support_tickets", "subscriptions"} & set(stats)
            and self.lake.exists("silver", "support_tickets_current")
            and self.lake.exists("silver", "subscriptions_current")
        ):
            stats["sla_breaches"] = self.refresh_sla_breaches()
        if self.wh:
            self.wh.log_batch(
                query,
                batch_id,
                rows_in=bronze.count(),
                rows_valid=sum(stats.values()),
                rows_dlq=0,
                rows_new=stats.get("sla_breaches", 0),
                duration_ms=int((time.time() - t0) * 1000),
            )
        bronze.unpersist()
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
        if self.cfg.alerts_topic and self.cfg.kafka_bootstrap and new.take(1):
            try:
                (
                    new.select(F.col("ticket_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
                    .write.format("kafka")
                    .option("kafka.bootstrap.servers", self.cfg.kafka_bootstrap)
                    .option("topic", self.cfg.alerts_topic)
                    .save()
                )
            except Exception as e:  # alerting is best-effort; the gold table is the system of record
                print(f"[cdc] alert publish skipped: {e}")
        return breaches.count()

    def foreach_batch(self, raw: DataFrame, batch_id: int) -> None:
        bronze = tr.to_bronze(raw)
        self.lake.insert_new(bronze, "bronze", "cdc_raw", OFFSET_KEYS)
        stats = self.process_bronze(bronze, batch_id)
        print(f"[cdc] batch={batch_id} {stats}")
