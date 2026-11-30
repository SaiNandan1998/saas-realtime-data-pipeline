"""Pure DataFrame transformations. No I/O here, so every rule is unit-testable on local Spark.

Kafka source columns used: key, value (binary), topic, partition, offset, timestamp.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline.config import SLA_TARGET_MINUTES

EVENT_TYPES = ["login", "feature_used", "api_call", "export"]

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("account_id", T.StringType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("feature", T.StringType()),
        T.StructField("event_ts", T.StringType()),
        T.StructField("properties", T.MapType(T.StringType(), T.StringType())),
    ]
)

# Debezium row images (JSON converter, schemas disabled; timestamptz -> ISO string, numeric -> string)
CDC_TABLES: dict[str, dict] = {
    "accounts": {
        "key": "account_id",
        "fields": [
            ("account_id", "string"),
            ("account_name", "string"),
            ("segment", "string"),
            ("region", "string"),
            ("created_at", "timestamp"),
        ],
    },
    "subscriptions": {
        "key": "subscription_id",
        "fields": [
            ("subscription_id", "string"),
            ("account_id", "string"),
            ("plan_name", "string"),
            ("seats", "int"),
            ("mrr", "decimal(12,2)"),
            ("status", "string"),
            ("started_at", "timestamp"),
            ("updated_at", "timestamp"),
        ],
    },
    "invoices": {
        "key": "invoice_id",
        "fields": [
            ("invoice_id", "string"),
            ("account_id", "string"),
            ("amount", "decimal(12,2)"),
            ("status", "string"),
            ("issued_at", "timestamp"),
            ("paid_at", "timestamp"),
            ("updated_at", "timestamp"),
        ],
    },
    "support_tickets": {
        "key": "ticket_id",
        "fields": [
            ("ticket_id", "string"),
            ("account_id", "string"),
            ("priority", "string"),
            ("status", "string"),
            ("created_at", "timestamp"),
            ("first_response_at", "timestamp"),
            ("resolved_at", "timestamp"),
            ("updated_at", "timestamp"),
        ],
    },
}


def kafka_meta() -> list[Column]:
    return [
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingest_ts"),
    ]


def to_bronze(raw: DataFrame) -> DataFrame:
    """Raw, immutable copy of every record (the replay source of truth)."""
    return raw.select(
        F.col("key").cast("string").alias("kafka_key"), F.col("value").cast("string").alias("payload"), *kafka_meta()
    )


# ------------------------------------------------------------------ product events
def parse_events(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split bronze records into (valid events, dead-letter records with a reason)."""
    p = bronze.withColumn("e", F.from_json("payload", EVENT_SCHEMA)).withColumn(
        "event_ts_parsed", F.col("e.event_ts").cast("timestamp")
    )
    reason = (
        F.when(F.col("e").isNull() | F.col("e.event_id").isNull(), F.lit("unparseable_or_missing_event_id"))
        .when(
            F.col("e.schema_version").isNull() | (F.col("e.schema_version") != 1), F.lit("unsupported_schema_version")
        )
        .when(F.col("e.account_id").isNull(), F.lit("missing_account_id"))
        .when(F.col("event_ts_parsed").isNull(), F.lit("invalid_event_ts"))
        .when(~F.col("e.event_type").isin(EVENT_TYPES), F.lit("unknown_event_type"))
    )
    p = p.withColumn("dlq_reason", reason)
    valid = p.where(F.col("dlq_reason").isNull()).select(
        "e.event_id",
        "e.account_id",
        "e.user_id",
        "e.event_type",
        "e.feature",
        F.col("event_ts_parsed").alias("event_ts"),
        F.col("e.properties").alias("properties"),
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        "ingest_ts",
    )
    dlq = p.where(F.col("dlq_reason").isNotNull()).select(
        "payload", "dlq_reason", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_ts", "ingest_ts"
    )
    return valid, dlq


def dedup_events(valid: DataFrame) -> DataFrame:
    """Keep the first occurrence (lowest partition/offset) of each event_id within the batch.
    Cross-batch duplicates are removed by the insert-only MERGE on event_id in the sink."""
    w = Window.partitionBy("event_id").orderBy("kafka_partition", "kafka_offset")
    return valid.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def usage_windows(events: DataFrame, window: str = "5 minutes") -> DataFrame:
    """Per-account usage in tumbling event-time windows."""
    return (
        events.groupBy("account_id", F.window("event_ts", window).alias("w"))
        .agg(
            F.count("*").alias("events"),
            F.countDistinct("user_id").alias("active_users"),
            F.sum(F.when(F.col("event_type") == "api_call", 1).otherwise(0)).alias("api_calls"),
            F.sum(F.when(F.col("event_type") == "login", 1).otherwise(0)).alias("logins"),
            F.sum(F.when(F.col("event_type") == "export", 1).otherwise(0)).alias("exports"),
            F.max("event_ts").alias("last_event_ts"),
        )
        .select(
            "account_id",
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "events",
            "active_users",
            "api_calls",
            "logins",
            "exports",
            "last_event_ts",
            F.current_timestamp().alias("computed_at"),
        )
    )


def affected_window_keys(events: DataFrame, window: str = "5 minutes") -> DataFrame:
    """(account_id, window_start) pairs touched by a micro-batch, so only those windows are recomputed.
    This is what makes late events correct: their old window is simply recomputed."""
    return events.select("account_id", F.window("event_ts", window).start.alias("window_start")).distinct()


# ------------------------------------------------------------------ CDC (Debezium)
def _row_struct(table: str) -> T.StructType:
    def t(kind: str) -> T.DataType:
        return T.IntegerType() if kind == "int" else T.StringType()

    return T.StructType([T.StructField(n, t(k)) for n, k in CDC_TABLES[table]["fields"]])


def parse_cdc(bronze: DataFrame, table: str) -> DataFrame:
    """Debezium envelope -> one row per change with the row image, op, LSN and source timestamp.
    Deletes take their values from `before`; `_is_deleted` marks them (soft delete downstream)."""
    row = _row_struct(table)
    env = T.StructType(
        [
            T.StructField("before", row),
            T.StructField("after", row),
            T.StructField("op", T.StringType()),
            T.StructField("ts_ms", T.LongType()),
            T.StructField(
                "source", T.StructType([T.StructField("lsn", T.LongType()), T.StructField("ts_ms", T.LongType())])
            ),
        ]
    )
    d = (
        bronze.where(F.col("payload").isNotNull())
        .withColumn("c", F.from_json("payload", env))
        .where("c.op IS NOT NULL")
    )
    img = F.when(F.col("c.op") == "d", F.col("c.before")).otherwise(F.col("c.after"))
    cols = []
    for name, kind in CDC_TABLES[table]["fields"]:
        v = img.getField(name)
        if kind == "timestamp":
            v = v.cast("timestamp")
        elif kind.startswith("decimal"):
            v = v.cast(kind)
        cols.append(v.alias(name))
    return d.select(
        *cols,
        F.col("c.op").alias("_op"),
        (F.col("c.op") == "d").alias("_is_deleted"),
        F.coalesce(F.col("c.source.lsn"), F.lit(0)).alias("_lsn"),
        (F.col("c.source.ts_ms") / 1000).cast("timestamp").alias("_source_ts"),
        "kafka_partition",
        "kafka_offset",
        F.current_timestamp().alias("_ingest_ts"),
    )


def latest_per_key(changes: DataFrame, key: str) -> DataFrame:
    """Collapse a batch to the newest change per primary key (LSN, then Kafka offset as tie-break).
    Debezium keys messages by PK, so per-key order within a partition is the commit order."""
    w = Window.partitionBy(key).orderBy(F.col("_lsn").desc(), F.col("kafka_offset").desc())
    return changes.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# ------------------------------------------------------------------ SLA breaches
def sla_target_expr(plan: Column, priority: Column) -> Column:
    expr = None
    for (p, prio), minutes in SLA_TARGET_MINUTES.items():
        cond = (plan == p) & (priority == prio)
        expr = F.when(cond, F.lit(minutes)) if expr is None else expr.when(cond, F.lit(minutes))
    return expr


def sla_breaches(tickets: DataFrame, subscriptions: DataFrame) -> DataFrame:
    """Tickets whose first response exceeded the target for the account's plan."""
    t = tickets.where(~F.col("_is_deleted") & F.col("first_response_at").isNotNull())
    s = subscriptions.where(~F.col("_is_deleted")).select("account_id", "plan_name")
    j = t.join(s, "account_id", "left").withColumn("plan_name", F.coalesce("plan_name", F.lit("Starter")))
    minutes = (F.col("first_response_at").cast("long") - F.col("created_at").cast("long")) / 60.0
    return (
        j.withColumn("_minutes", minutes)
        .withColumn("response_minutes", F.round("_minutes", 1))
        .withColumn("target_minutes", sla_target_expr(F.col("plan_name"), F.col("priority")))
        .where(F.col("_minutes") > F.col("target_minutes"))  # compare exact minutes, display rounded
        .select(
            "ticket_id",
            "account_id",
            "plan_name",
            "priority",
            "created_at",
            "first_response_at",
            "response_minutes",
            "target_minutes",
            F.round(F.col("_minutes") - F.col("target_minutes"), 1).alias("minutes_over"),
            F.current_timestamp().alias("detected_at"),
        )
    )
