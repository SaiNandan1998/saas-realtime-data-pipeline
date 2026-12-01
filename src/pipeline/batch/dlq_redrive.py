"""DLQ redrive: after a parser/schema fix is deployed, push dead-lettered records back through the
same processing code.

    python -m pipeline.batch.dlq_redrive --what events      # or cdc / all
    python -m pipeline.batch.dlq_redrive --dry-run          # only report what would recover

  * Records that now parse are merged into silver/gold/warehouse exactly like live data (the same
    idempotent MERGEs, so a record already recovered, or a duplicate of a live event, can't be counted twice).
  * Recovered records are logged in silver.dlq_redrive_log and marked 'recovered' in ops.dlq_records;
    they are kept in the DLQ table for audit. Records that still fail stay 'open' with their reason.
  * CDC records go through the LSN guard, so redriving an old change can never overwrite newer state.
"""

from __future__ import annotations

import argparse
from collections import Counter

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.config import Config
from pipeline.ops.warehouse import Warehouse
from pipeline.spark import transforms as tr
from pipeline.spark.lakehouse import Lakehouse
from pipeline.spark.processing import OFFSET_KEYS, CDCProcessor, EventsProcessor
from pipeline.spark.session import build_session


def _pending(lake: Lakehouse, dlq_table: str, source: str) -> DataFrame | None:
    if not lake.exists("silver", dlq_table):
        return None
    dlq = lake.read("silver", dlq_table)
    if lake.exists("silver", "dlq_redrive_log"):
        done = lake.read("silver", "dlq_redrive_log").where(F.col("source") == source).select(*OFFSET_KEYS)
        dlq = dlq.join(done, OFFSET_KEYS, "left_anti")
    return dlq


def _as_bronze(dlq: DataFrame) -> DataFrame:
    return dlq.select(
        F.lit(None).cast("string").alias("kafka_key"),
        "payload",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        "ingest_ts",
    )


def _log(lake: Lakehouse, wh: Warehouse | None, recovered: DataFrame, source: str) -> int:
    rec = recovered.select(*OFFSET_KEYS).distinct().withColumn("source", F.lit(source))
    rec = rec.withColumn("redriven_at", F.current_timestamp()).localCheckpoint()
    n = rec.count()
    if n:
        lake.insert_new(rec, "silver", "dlq_redrive_log", [*OFFSET_KEYS, "source"])
        if wh:
            keys = [list(r) for r in rec.select(*OFFSET_KEYS).collect()]
            with wh.connect() as con, con.cursor() as cur:
                cur.executemany(
                    "UPDATE ops.dlq_records SET status = 'recovered', recovered_at = now() "
                    "WHERE kafka_topic = %s AND kafka_partition = %s AND kafka_offset = %s",
                    keys,
                )
                con.commit()
    return n


def redrive(spark, cfg: Config, what: str = "all", warehouse: bool = True, dry_run: bool = False) -> dict:
    lake = Lakehouse(spark, cfg)
    wh = Warehouse(cfg.warehouse_url) if warehouse else None
    if wh:
        wh.ensure_schema()
    out: dict[str, dict] = {}

    if what in ("all", "events"):
        pending = _pending(lake, "product_events_dlq", "events")
        if pending is not None and pending.take(1):
            b = _as_bronze(pending).localCheckpoint()
            valid, still_bad = tr.parse_events(b, cfg.pii_hash_key)
            res = {"attempted": b.count(), "recovered": valid.count()}
            res["still_failing"] = dict(Counter(r[0] for r in still_bad.select("dlq_reason").collect()))
            if not dry_run and res["recovered"]:
                EventsProcessor(lake, wh, cfg).process_bronze(b, batch_id=-2, query="dlq_redrive_events")
                _log(lake, wh, b.join(still_bad.select(*OFFSET_KEYS), OFFSET_KEYS, "left_anti"), "events")
            out["events"] = res

    if what in ("all", "cdc"):
        pending = _pending(lake, "cdc_dlq", "cdc")
        if pending is not None and pending.take(1):
            b = _as_bronze(pending).localCheckpoint()
            res = {"attempted": b.count(), "recovered": 0, "still_failing": {}}
            recovered = []
            for (topic,) in b.select("kafka_topic").distinct().collect():
                table = topic.rsplit(".", 1)[-1]
                if table not in tr.CDC_TABLES:
                    continue
                ok, bad = tr.split_cdc(b.where(F.col("kafka_topic") == topic), table)
                res["recovered"] += ok.count()
                for (reason,) in bad.select("dlq_reason").collect():
                    res["still_failing"][reason] = res["still_failing"].get(reason, 0) + 1
                recovered.append(ok.select(F.lit(topic).alias("kafka_topic"), "kafka_partition", "kafka_offset"))
            if not dry_run and res["recovered"]:
                CDCProcessor(lake, wh, cfg).process_bronze(b, batch_id=-2, query="dlq_redrive_cdc")
                for r in recovered:
                    _log(lake, wh, r, "cdc")
            out["cdc"] = res
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--what", choices=["all", "events", "cdc"], default="all")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    cfg = Config()
    spark = build_session("dlq_redrive", cfg, kafka=False)
    print(redrive(spark, cfg, a.what, dry_run=a.dry_run))


if __name__ == "__main__":
    main()
