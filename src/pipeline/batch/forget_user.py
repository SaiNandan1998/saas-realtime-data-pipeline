"""Right to be forgotten (GDPR Art. 17 / CCPA deletion) for one end user.

    python -m pipeline.batch.forget_user --user-id ACC-0007-U012 --request-id DSR-2026-0042

Bronze is "immutable" for replay, so erasure is the one sanctioned exception. In order:
  1. Remove the user's raw events from bronze and the DLQ (matched on the raw id inside the payload).
  2. Remove their events from silver (matched on the keyed hash; silver never holds the raw id).
  3. Recompute the usage windows those events were in, in the lake and the warehouse. Windows left
     with no events are deleted, so aggregates no longer reflect the user.
  4. Write an audit row to ops.erasure_log with the hash only (the audit trail must not re-identify).
  5. On Iceberg, expire older snapshots so the deleted rows are physically removed, not just hidden
     (time travel to before the deletion is intentionally lost).

Later replays can't bring the user back because their records are gone from bronze. Kafka keeps raw
events only for the topic retention (7 days here), which must stay inside the erasure deadline.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import UTC, datetime

from pyspark.sql import functions as F

from pipeline.config import Config
from pipeline.ops.warehouse import Warehouse
from pipeline.spark import transforms as tr
from pipeline.spark.lakehouse import Lakehouse
from pipeline.spark.processing import EventsProcessor
from pipeline.spark.session import build_session


def _sql_str(v: str) -> str:
    return "'" + v.replace("'", "''") + "'"


def forget_user(spark, cfg: Config, user_id: str, request_id: str | None = None, warehouse: bool = True) -> dict:
    lake = Lakehouse(spark, cfg)
    wh = Warehouse(cfg.warehouse_url) if warehouse else None
    if wh:
        wh.ensure_schema()
    request_id = request_id or f"DSR-{uuid.uuid4().hex[:10]}"
    user_hash = spark.range(1).select(tr.pseudonymize(F.lit(user_id), cfg.pii_hash_key)).first()[0]
    raw_match = f"get_json_object(payload, '$.user_id') = {_sql_str(user_id)}"

    # windows to recompute: taken from silver before deleting
    keys = None
    if lake.exists("silver", "product_events"):
        keys = (
            lake.read("silver", "product_events")
            .where(F.col("user_hash") == user_hash)
            .select("account_id", F.window("event_ts", cfg.window).start.alias("window_start"))
            .distinct()
            .localCheckpoint()
        )

    rows_bronze = lake.delete_where("bronze", "product_events_raw", raw_match)
    rows_dlq = lake.delete_where("silver", "product_events_dlq", raw_match)
    rows_silver = lake.delete_where("silver", "product_events", f"user_hash = {_sql_str(user_hash)}")

    recomputed = removed = 0
    if keys is not None and keys.take(1):
        proc = EventsProcessor(lake, wh, cfg)
        recomputed = proc.recompute_windows(keys, proc.tracker("forget_user", -3)).count()
        removed = proc.last_emptied

    if lake.iceberg:  # physically remove the deleted rows from storage
        now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        for t in ("bronze.product_events_raw", "silver.product_events", "silver.product_events_dlq"):
            if spark.catalog.tableExists(f"{cfg.catalog}.{t}"):
                spark.sql(
                    f"CALL {cfg.catalog}.system.expire_snapshots(table => '{t}', "
                    f"older_than => TIMESTAMP '{now}', retain_last => 1)"
                )

    result = {
        "request_id": request_id,
        "user_hash": user_hash,
        "rows_bronze": rows_bronze,
        "rows_silver": rows_silver,
        "rows_dlq": rows_dlq,
        "windows_recomputed": recomputed,
        "windows_removed": removed,
    }
    if wh:
        wh.upsert("ops.erasure_log", list(result), [list(result.values())], ["request_id"])
    return result


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--user-id", required=True)
    ap.add_argument("--request-id")
    a = ap.parse_args()
    cfg = Config()
    spark = build_session("forget_user", cfg, kafka=False)
    print(forget_user(spark, cfg, a.user_id, a.request_id))


if __name__ == "__main__":
    main()
