"""Iceberg table maintenance (scheduled by Airflow): compact small files written by micro-batches,
expire old snapshots and rewrite manifests. Streaming writes create many small files; this keeps
reads fast and storage bounded."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pipeline.config import Config
from pipeline.spark.session import build_session

TABLES = [
    "bronze.product_events_raw",
    "bronze.cdc_raw",
    "silver.product_events",
    "silver.product_events_dlq",
    "gold.account_usage_5min",
    "gold.event_rate_1min",
    "silver.support_tickets_current",
    "silver.subscriptions_current",
    "silver.invoices_current",
    "silver.accounts_current",
    "gold.sla_breaches",
]


def main() -> None:
    cfg = Config()
    if cfg.table_format != "iceberg":
        print("maintenance only applies to Iceberg tables")
        return
    spark = build_session("maintenance", cfg, kafka=False)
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
