"""Replay / backfill: rebuild silver, gold and the warehouse from the immutable bronze layer.

Use it after fixing a transformation bug, adding a column, or recovering from a corrupted
downstream table. Because every write is an idempotent MERGE/upsert, replaying data that was
already processed changes nothing, which is checked in CI.

    python -m pipeline.batch.replay --what events --since 2026-11-30T00:00:00
"""

from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from pipeline.config import Config
from pipeline.ops.warehouse import Warehouse
from pipeline.spark.lakehouse import Lakehouse
from pipeline.spark.processing import CDCProcessor, EventsProcessor
from pipeline.spark.session import build_session


def replay(spark, cfg: Config, what: str = "all", since: str | None = None, warehouse: bool = True) -> dict:
    lake = Lakehouse(spark, cfg)
    wh = Warehouse(cfg.warehouse_url) if warehouse else None
    out = {}
    if what in ("all", "events") and lake.exists("bronze", "product_events_raw"):
        b = lake.read("bronze", "product_events_raw")
        if since:
            b = b.where(F.col("ingest_ts") >= F.lit(since).cast("timestamp"))
        out["events"] = EventsProcessor(lake, wh, cfg).process_bronze(b, batch_id=-1, query="replay_events")
    if what in ("all", "cdc") and lake.exists("bronze", "cdc_raw"):
        b = lake.read("bronze", "cdc_raw")
        if since:
            b = b.where(F.col("ingest_ts") >= F.lit(since).cast("timestamp"))
        out["cdc"] = CDCProcessor(lake, wh, cfg).process_bronze(b, batch_id=-1, query="replay_cdc")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--what", choices=["all", "events", "cdc"], default="all")
    ap.add_argument("--since")
    a = ap.parse_args()
    cfg = Config()
    spark = build_session("replay", cfg, kafka=False)
    print(replay(spark, cfg, a.what, a.since))


if __name__ == "__main__":
    main()
