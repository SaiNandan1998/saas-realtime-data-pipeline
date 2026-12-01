"""Lakehouse maintenance (scheduled hourly by Airflow).

* Retention: bronze keeps raw data for BRONZE_RETENTION_DAYS (the replay window) and the DLQ for
  DLQ_RETENTION_DAYS. Raw payloads can contain personal data, so they are not kept forever.
  Trade-off: you can only replay / backfill as far back as bronze retention.
* Iceberg: compact the small files written by micro-batches, expire old snapshots (which is also
  what physically deletes rows removed by retention or erasure) and rewrite manifests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pipeline.config import Config
from pipeline.spark.lakehouse import Lakehouse
from pipeline.spark.session import build_session

TABLES = [
    "bronze.product_events_raw",
    "bronze.cdc_raw",
    "silver.product_events",
    "silver.product_events_dlq",
    "silver.cdc_dlq",
    "gold.account_usage_5min",
    "gold.event_rate_1min",
    "silver.support_tickets_current",
    "silver.subscriptions_current",
    "silver.invoices_current",
    "silver.accounts_current",
    "gold.sla_breaches",
]


RETENTION = [  # (layer, table, setting)
    ("bronze", "product_events_raw", "bronze_retention_days"),
    ("bronze", "cdc_raw", "bronze_retention_days"),
    ("silver", "product_events_dlq", "dlq_retention_days"),
    ("silver", "cdc_dlq", "dlq_retention_days"),
]


def apply_retention(lake: Lakehouse, cfg: Config, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    out = {}
    for layer, table, setting in RETENTION:
        cutoff = (now - timedelta(days=getattr(cfg, setting))).strftime("%Y-%m-%d %H:%M:%S")
        out[f"{layer}.{table}"] = lake.delete_where(layer, table, f"ingest_ts < TIMESTAMP '{cutoff}'")
    return out


def main() -> None:
    cfg = Config()
    spark = build_session("maintenance", cfg, kafka=False)
    print(f"[maintenance] retention: {apply_retention(Lakehouse(spark, cfg), cfg)}")
    if cfg.table_format != "iceberg":
        return
    c = cfg.catalog
    # procedure arguments must be literals, so the cutoff is computed here
    cutoff = (datetime.now(UTC) - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    for t in TABLES:
        if not spark.catalog.tableExists(f"{c}.{t}"):
            continue
        files = spark.sql(
            f"CALL {c}.system.rewrite_data_files(table => '{t}', options => map('min-input-files', '2'))"
        ).first()
        spark.sql(
            f"CALL {c}.system.expire_snapshots(table => '{t}', older_than => TIMESTAMP '{cutoff}', retain_last => 10)"
        )
        spark.sql(f"CALL {c}.system.rewrite_manifests('{t}')")
        print(f"[maintenance] {t}: rewrote {files[0]} files into {files[1]}")


if __name__ == "__main__":
    main()
