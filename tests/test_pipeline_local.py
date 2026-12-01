"""End-to-end run of the real streaming application on local Spark.

Kafka is replaced by JSON-lines files with Kafka-shaped records (several files = several micro-batches)
and Iceberg by the Parquet fallback; the warehouse is a real Postgres (TEST_WAREHOUSE_URL).
The docker-compose CI job runs the same checks against Redpanda + Debezium + Iceberg.
"""

import json
import os
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest

from debezium import envelope, kafka_record
from pipeline.config import SLA_TARGET_MINUTES, Config
from pipeline.producers.events_producer import account_ids, build_events

WH = os.getenv("TEST_WAREHOUSE_URL")
pytestmark = pytest.mark.skipif(not WH, reason="TEST_WAREHOUSE_URL not set")


def write_files(d: Path, name: str, records: list[dict], parts: int) -> None:
    d.mkdir(parents=True, exist_ok=True)
    size = -(-len(records) // parts)
    for i in range(parts):
        with (d / f"{name}_{i:03d}.json").open("w") as f:
            for r in records[i * size : (i + 1) * size]:
                f.write(json.dumps(r) + "\n")


def cdc_scenario(base: datetime):
    """Ticket + subscription changes with out-of-order delivery, deletes and an upgrade.
    Returns Kafka-shaped records and the expected final state."""
    rng = random.Random(3)
    recs, expected_tickets, subs = [], {}, {}
    lsn, off = 1000, {"tickets": 0, "subs": 0}

    def rec(table, key, value):
        topic = f"oltp.app.{table}"
        k = "tickets" if table == "support_tickets" else "subs"
        off[k] += 1
        recs.append(kafka_record(topic, key, value, 0, off[k], base.isoformat()))

    for i in range(1, 11):  # snapshot of subscriptions
        plan = ["Starter", "Growth", "Enterprise"][i % 3]
        row = {
            "subscription_id": f"SUB-{i:04d}",
            "account_id": f"ACC-{i:04d}",
            "plan_name": plan,
            "seats": 10,
            "mrr": "250.00",
            "status": "active",
            "started_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        }
        lsn += 1
        rec("subscriptions", row["subscription_id"], envelope("r", None, row, lsn))
        subs[row["account_id"]] = row
    for t in range(1, 41):
        acct = f"ACC-{rng.randint(1, 10):04d}"
        prio = rng.choice(["P1", "P2", "P3", "P4"])
        created = base - timedelta(minutes=rng.randint(60, 600))
        row = {
            "ticket_id": f"TKT-{t:06d}",
            "account_id": acct,
            "priority": prio,
            "status": "open",
            "created_at": created.isoformat(),
            "first_response_at": None,
            "resolved_at": None,
            "updated_at": created.isoformat(),
        }
        lsn += 1
        rec("support_tickets", row["ticket_id"], envelope("c", None, row, lsn))
        expected_tickets[row["ticket_id"]] = row
    # upgrade ACC-0001 to Enterprise (affects SLA targets of its tickets)
    old = subs["ACC-0001"]
    new = dict(old, plan_name="Enterprise", seats=20, mrr="2200.00")
    lsn += 1
    rec("subscriptions", new["subscription_id"], envelope("u", old, new, lsn))
    subs["ACC-0001"] = new
    for t in range(1, 31):  # respond to 30 tickets, some breaching
        tid = f"TKT-{t:06d}"
        row = expected_tickets[tid]
        created = datetime.fromisoformat(row["created_at"])
        minutes = rng.choice([5, 20, 90, 300, 2000])
        upd = dict(row, status="responded", first_response_at=(created + timedelta(minutes=minutes)).isoformat())
        lsn += 1
        rec("support_tickets", tid, envelope("u", row, upd, lsn))
        expected_tickets[tid] = upd
    stale = dict(expected_tickets["TKT-000002"], status="open", first_response_at=None)
    rec("support_tickets", "TKT-000002", envelope("u", stale, stale, 1001))  # older change (LSN 1001) delivered late
    for t in (39, 40):  # deletes
        tid = f"TKT-{t:06d}"
        lsn += 1
        rec("support_tickets", tid, envelope("d", expected_tickets.pop(tid), None, lsn))
    breaches = set()
    for tid, row in expected_tickets.items():
        if row["first_response_at"]:
            mins = (
                datetime.fromisoformat(row["first_response_at"]) - datetime.fromisoformat(row["created_at"])
            ).total_seconds() / 60
            if mins > SLA_TARGET_MINUTES[(subs[row["account_id"]]["plan_name"], row["priority"])]:
                breaches.add(tid)
    return recs, expected_tickets, breaches


@pytest.fixture(scope="module")
def run(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("e2e")
    with psycopg.connect(WH, autocommit=True) as con:
        con.execute("DROP SCHEMA IF EXISTS realtime CASCADE")
        con.execute("DROP SCHEMA IF EXISTS ops CASCADE")
    os.environ.update(
        TABLE_FORMAT="parquet",
        LAKEHOUSE_PATH=str(tmp / "lake"),
        CHECKPOINT_PATH=str(tmp / "ck"),
        WAREHOUSE_URL=WH,
        ALERTS_TOPIC="",
        DLQ_TOPIC="",
        CDC_DLQ_TOPIC="",
        USAGE_WINDOW="5 minutes",
    )
    cfg = Config()
    base = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    messages, manifest, _ = build_events(1500, 7, base, account_ids(10))
    ev_records = [
        kafka_record(cfg.events_topic, k, v.decode(), i % 3, i, base.isoformat()) for i, (k, v) in enumerate(messages)
    ]
    cdc_records, exp_tickets, exp_breaches = cdc_scenario(base)
    src = tmp / "source"
    write_files(src, "a_events", ev_records, 3)
    write_files(src, "b_cdc", cdc_records, 2)

    from pipeline.spark.streaming_app import start

    _, qs = start(cfg, "files", str(src), once=True, spark=spark)
    for q in qs:
        q.awaitTermination()
    return {"cfg": cfg, "manifest": manifest, "tickets": exp_tickets, "breaches": exp_breaches, "src": src}


def wh(sql):
    with psycopg.connect(WH) as con:
        return con.execute(sql).fetchall()


def test_exactly_once_events(spark, run):
    from pipeline.spark.lakehouse import Lakehouse

    lake, m = Lakehouse(spark, run["cfg"]), run["manifest"]
    silver = lake.read("silver", "product_events")
    assert silver.count() == m.unique_valid_events  # duplicates removed
    assert silver.select("event_id").distinct().count() == m.unique_valid_events
    assert lake.read("silver", "product_events_dlq").count() == m.malformed
    assert lake.read("bronze", "product_events_raw").count() == m.sent_messages
    gold_total = lake.read("gold", "account_usage_5min").agg({"events": "sum"}).first()[0]
    assert gold_total == m.unique_valid_events  # late events included in their windows
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min")[0][0] == m.unique_valid_events


def test_cdc_current_state_matches_source(run):
    got = dict(wh("SELECT ticket_id, status FROM realtime.support_tickets_current WHERE NOT _is_deleted"))
    assert got == {k: v["status"] for k, v in run["tickets"].items()}  # out-of-order change ignored, deletes applied
    assert (
        wh("SELECT plan_name FROM realtime.subscriptions_current WHERE account_id = 'ACC-0001'")[0][0] == "Enterprise"
    )


def test_sla_breaches_match_expected(run):
    assert {r[0] for r in wh("SELECT ticket_id FROM realtime.sla_breaches")} == run["breaches"]
    assert len(run["breaches"]) > 0


def test_ops_metrics_recorded(run):
    assert wh("SELECT count(*) FROM ops.batch_log WHERE query = 'events'")[0][0] >= 3
    assert wh("SELECT count(*) FROM ops.stream_progress")[0][0] >= 3


def test_replay_from_bronze_is_idempotent(spark, run):
    from pipeline.batch.replay import replay
    from pipeline.spark.lakehouse import Lakehouse

    before = wh("SELECT count(*), sum(events) FROM realtime.account_usage_5min")[0]
    tickets_before = wh("SELECT count(*) FROM realtime.support_tickets_current")[0][0]
    out = replay(spark, run["cfg"])
    assert out["events"]["rows_new"] == 0
    lake = Lakehouse(spark, run["cfg"])
    assert lake.read("silver", "product_events").count() == run["manifest"].unique_valid_events
    assert wh("SELECT count(*), sum(events) FROM realtime.account_usage_5min")[0] == before
    assert wh("SELECT count(*) FROM realtime.support_tickets_current")[0][0] == tickets_before


def test_restart_with_checkpoint_does_not_reprocess(spark, run):
    from pipeline.spark.streaming_app import start

    n_batches = wh("SELECT count(*) FROM ops.batch_log WHERE query = 'events'")[0][0]
    _, qs = start(run["cfg"], "files", str(run["src"]), once=True, spark=spark)
    for q in qs:
        q.awaitTermination()
    assert wh("SELECT count(*) FROM ops.batch_log WHERE query = 'events'")[0][0] == n_batches


def test_dq_lake_checks_pass(spark, run):
    from dataclasses import asdict

    from pipeline.batch.dq_checks import lake_checks

    checks = lake_checks(spark, run["cfg"], asdict(run["manifest"]))
    assert [c.name for c in checks if not c.passed] == []
    assert len(checks) >= 6
