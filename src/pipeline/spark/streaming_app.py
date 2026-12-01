"""The streaming application: three Structured Streaming queries running in one Spark driver.

  1. events  (foreachBatch)  app.product_events -> bronze -> silver/DLQ -> gold usage windows -> warehouse
  2. event_rate_1min         app.product_events -> stateful windowed count with a 10-minute watermark
                             (classic low-latency aggregation; once a window is finalized, events that arrive
                             later for it are dropped here, while query 1 still corrects their windows exactly.
                             Spark guarantees not to drop data newer than the watermark; older data is
                             dropped only after its window state has been evicted)
  3. cdc     (foreachBatch)  oltp.app.* Debezium topics -> bronze change log -> silver current state
                             -> SLA breaches (+ alert events) -> warehouse

Checkpoints store Kafka offsets and state, so a restart resumes exactly where it stopped.
SOURCE=files reads JSON-lines files with Kafka-shaped records instead (used by local tests).
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline.config import Config
from pipeline.ops.warehouse import Warehouse
from pipeline.spark import transforms as tr
from pipeline.spark.lakehouse import Lakehouse
from pipeline.spark.listener import ProgressToWarehouse
from pipeline.spark.processing import CDCProcessor, EventsProcessor
from pipeline.spark.session import build_session

FILE_SCHEMA = T.StructType(
    [
        T.StructField("key", T.StringType()),
        T.StructField("value", T.StringType()),
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
    ]
)


def read_stream(
    spark: SparkSession,
    cfg: Config,
    source: str,
    *,
    topic: str | None = None,
    pattern: str | None = None,
    files_dir: str | None = None,
) -> DataFrame:
    if source == "files":
        df = spark.readStream.schema(FILE_SCHEMA).option("maxFilesPerTrigger", 1).json(files_dir)
        if topic:
            df = df.where(F.col("topic") == topic)
        if pattern:
            df = df.where(F.col("topic").rlike(pattern))
        return df
    r = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("startingOffsets", cfg.starting_offsets)
        .option("failOnDataLoss", cfg.fail_on_data_loss)
        .option("maxOffsetsPerTrigger", 20000)
    )
    r = r.option("subscribe", topic) if topic else r.option("subscribePattern", pattern)
    return r.load()


def start(
    cfg: Config,
    source: str = "kafka",
    files_dir: str | None = None,
    once: bool = False,
    spark: SparkSession | None = None,
    warehouse: bool = True,
):
    spark = spark or build_session("saas-realtime-pipeline", cfg, kafka=source == "kafka")
    spark.sparkContext.setLogLevel("WARN")
    lake = Lakehouse(spark, cfg)
    wh = Warehouse(cfg.warehouse_url) if warehouse else None
    if wh:
        wh.ensure_schema()
        spark.streams.addListener(ProgressToWarehouse(wh))

    trig = {"availableNow": True} if once else {"processingTime": cfg.trigger}
    ck = Path(cfg.checkpoint_path)
    events_proc, cdc_proc = EventsProcessor(lake, wh, cfg), CDCProcessor(lake, wh, cfg)

    q_events = (
        read_stream(spark, cfg, source, topic=cfg.events_topic, files_dir=files_dir)
        .writeStream.queryName("events")
        .option("checkpointLocation", str(ck / "events"))
        .foreachBatch(events_proc.foreach_batch)
        .trigger(**trig)
        .start()
    )

    valid, _ = tr.parse_events(
        tr.to_bronze(read_stream(spark, cfg, source, topic=cfg.events_topic, files_dir=files_dir))
    )
    rate = (
        valid.withWatermark("event_ts", cfg.watermark)
        .groupBy(F.window("event_ts", "1 minute").alias("w"))
        .agg(F.count("*").alias("events"), F.approx_count_distinct("account_id").alias("accounts"))
        .select(F.col("w.start").alias("minute_start"), F.col("w.end").alias("minute_end"), "events", "accounts")
    )
    w = (
        rate.writeStream.queryName("event_rate_1min")
        .outputMode("append")
        .option("checkpointLocation", str(ck / "event_rate_1min"))
        .trigger(**trig)
    )
    if lake.iceberg:
        if not lake.exists("gold", "event_rate_1min"):
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {lake.name('gold', 'event_rate_1min')} "
                "(minute_start timestamp, minute_end timestamp, events bigint, accounts bigint) USING iceberg"
            )
        q_rate = w.toTable(lake.name("gold", "event_rate_1min"))
    else:
        q_rate = w.format("parquet").option("path", lake.name("gold", "event_rate_1min")).start()

    cdc_pattern = "^" + re.escape(cfg.cdc_prefix) + r"\..*"
    q_cdc = (
        read_stream(spark, cfg, source, pattern=cdc_pattern, files_dir=files_dir)
        .writeStream.queryName("cdc")
        .option("checkpointLocation", str(ck / "cdc"))
        .foreachBatch(cdc_proc.foreach_batch)
        .trigger(**trig)
        .start()
    )
    return spark, [q_events, q_rate, q_cdc]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--files-dir")
    ap.add_argument("--once", action="store_true", help="process what is available, then stop (availableNow)")
    a = ap.parse_args()
    spark, queries = start(Config(), a.source, a.files_dir, a.once)
    if a.once:
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
