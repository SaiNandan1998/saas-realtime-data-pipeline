"""Data-quality and reconciliation suite. Writes results to ops.dq_results and exits non-zero on failure.

Checks the pipeline end to end, not just column rules:
  * uniqueness / null keys in silver
  * gold totals == silver totals == warehouse totals (nothing lost or double counted)
  * CDC reconciliation: every source table equals its current-state table in the warehouse
  * SLA breaches recomputed independently in SQL on the source == pipeline output
  * with --manifest: silver == unique events the producer sent, DLQ == malformed messages sent
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import psycopg

from pipeline.config import SLA_TARGET_MINUTES, Config
from pipeline.ops.warehouse import Warehouse

CDC_COMPARE = {
    "accounts": ("account_id", ["segment", "region"]),
    "subscriptions": ("subscription_id", ["plan_name", "seats", "status"]),
    "invoices": ("invoice_id", ["status", "amount"]),
    "support_tickets": ("ticket_id", ["priority", "status", "first_response_at"]),
}


@dataclass
class Check:
    name: str
    passed: bool
    observed: object
    expected: object


def _q(url: str, sql: str):
    with psycopg.connect(url) as con:
        return con.execute(sql).fetchall()


def lake_checks(spark, cfg: Config, manifest: dict | None) -> list[Check]:
    from pipeline.spark.lakehouse import Lakehouse

    lake = Lakehouse(spark, cfg)
    if not lake.exists("silver", "product_events"):
        return [Check("silver_exists", False, "missing", "table")]
    silver = lake.read("silver", "product_events")
    n, n_ids = silver.count(), silver.select("event_id").distinct().count()
    nulls = silver.where("event_id IS NULL OR account_id IS NULL OR event_ts IS NULL").count()
    gold = lake.read("gold", "account_usage_5min").agg({"events": "sum"}).first()[0] or 0
    wh_total = _q(cfg.warehouse_url, "SELECT coalesce(sum(events), 0) FROM realtime.account_usage_5min")[0][0]
    out = [
        Check("silver_event_id_unique", n == n_ids, n_ids, n),
        Check("silver_no_null_keys", nulls == 0, nulls, 0),
        Check("gold_total_equals_silver", gold == n, gold, n),
        Check("warehouse_total_equals_silver", wh_total == n, wh_total, n),
        Check(  # governance: silver holds only the keyed hash, never the raw user id
            "silver_has_no_raw_user_id",
            "user_id" not in silver.columns and silver.where("length(user_hash) != 64").count() == 0,
            "user_hash only" if "user_id" not in silver.columns else "user_id present",
            "user_hash only",
        ),
    ]
    if lake.exists("gold", "event_rate_1min"):
        rate = lake.read("gold", "event_rate_1min").agg({"events": "sum"}).first()[0] or 0
        out.append(Check("watermarked_rate_not_above_silver", rate <= n, rate, f"<= {n}"))
    if manifest:
        dlq = lake.read("silver", "product_events_dlq").count() if lake.exists("silver", "product_events_dlq") else 0
        out += [
            Check(
                "silver_equals_unique_events_sent",
                n == manifest["unique_valid_events"],
                n,
                manifest["unique_valid_events"],
            ),
            Check("dlq_equals_malformed_sent", dlq == manifest["malformed"], dlq, manifest["malformed"]),
        ]
    return out


def cdc_checks(cfg: Config) -> list[Check]:
    out = []
    for table, (key, cols) in CDC_COMPARE.items():
        src = {
            r[0]: tuple(map(str, r[1:])) for r in _q(cfg.oltp_url, f"SELECT {key}, {', '.join(cols)} FROM app.{table}")
        }
        dst = {
            r[0]: tuple(map(str, r[1:]))
            for r in _q(
                cfg.warehouse_url,
                f"SELECT {key}, {', '.join(cols)} FROM realtime.{table}_current WHERE NOT _is_deleted",
            )
        }
        diff = len(set(src.items()) ^ set(dst.items()))
        out.append(
            Check(f"cdc_reconciled_{table}", diff == 0, f"{len(dst)} rows, {diff} mismatched", f"{len(src)} rows")
        )
    cases = " ".join(
        f"WHEN s.plan_name = '{p}' AND t.priority = '{q}' THEN {m}" for (p, q), m in SLA_TARGET_MINUTES.items()
    )
    expected = {
        r[0]
        for r in _q(
            cfg.oltp_url,
            f"""
        SELECT t.ticket_id FROM app.support_tickets t JOIN app.subscriptions s USING (account_id)
        WHERE t.first_response_at IS NOT NULL
          AND extract(epoch FROM t.first_response_at - t.created_at) / 60.0 > CASE {cases} END""",
        )
    }
    got = {r[0] for r in _q(cfg.warehouse_url, "SELECT ticket_id FROM realtime.sla_breaches")}
    out.append(Check("sla_breaches_match_source", got == expected, len(got), len(expected)))
    return out


def volume_checks(cfg: Config) -> list[Check]:
    from pipeline.ops.anomaly import check_warehouse_volume
    from pipeline.ops.warehouse import Warehouse

    v = check_warehouse_volume(Warehouse(cfg.warehouse_url))
    return [
        Check(
            "event_volume_within_normal_range",
            not v.anomalous,
            f"{v.current:.0f} events/5min ({v.reason}, z={v.score:.1f})",
            f"near baseline {v.baseline:.0f}",
        )
    ]


def run(spark, cfg: Config, manifest: dict | None) -> list[Check]:
    return lake_checks(spark, cfg, manifest) + cdc_checks(cfg) + volume_checks(cfg)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest")
    ap.add_argument("--wait", type=int, default=0, help="keep re-checking up to N seconds until all pass")
    a = ap.parse_args()
    cfg = Config()
    from pipeline.spark.session import build_session

    spark = build_session("dq_checks", cfg, kafka=False)
    manifest = json.loads(Path(a.manifest).read_text()) if a.manifest else None
    deadline = time.time() + a.wait
    while True:
        try:
            checks = run(spark, cfg, manifest)
        except Exception as e:  # tables may not exist yet while the pipeline warms up
            checks = [Check("dq_suite_ran", False, repr(e)[:200], "no error")]
        failed = [c for c in checks if not c.passed]
        if not failed or time.time() > deadline:
            break
        print(f"[dq] {len(failed)} pending: {[c.name for c in failed]} - retrying")
        time.sleep(15)
    run_id = uuid.uuid4().hex[:12]
    wh = Warehouse(cfg.warehouse_url)
    wh.ensure_schema()
    wh.upsert(
        "ops.dq_results",
        ["run_id", "check_name", "passed", "observed", "expected"],
        [[run_id, c.name, c.passed, str(c.observed), str(c.expected)] for c in checks],
        ["run_id", "check_name"],
    )
    for c in checks:
        print(f"{'PASS' if c.passed else 'FAIL'}  {c.name:40s} observed={c.observed}  expected={c.expected}")
    if failed:
        from pipeline.ops.alerting import send_alert

        send_alert(
            f"Data quality failed: {len(failed)} of {len(checks)} checks",
            "\n".join(f"{c.name}: observed={c.observed} expected={c.expected}" for c in failed),
            severity="critical",
            source="data_quality",
            wh=wh,
            dedup_key="dq:" + ",".join(sorted(c.name for c in failed)),
        )
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
