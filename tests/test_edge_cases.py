"""Failure and edge-case scenarios, each run against the real processing code.

1. An event 3 hours late (far past the 10-minute watermark) still corrects its gold window and the
   warehouse, while the low-latency watermarked rate query drops it (the deliberate trade-off).
2. A crash after the lake write but before the warehouse write: retrying the same batch gives the
   same final numbers, with nothing double counted.
3. A producer retry delivers the same event again two batches later, at a new offset: counted once.
4. CDC: an older change (lower LSN) arriving in a later batch never overwrites newer state, and a
   late update can't bring a deleted row back.
5. Backfill: gold and warehouse output are wiped, then rebuilt from bronze with identical totals.
"""

import json
import os
import shutil
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest

from debezium import envelope, kafka_record

WH = os.getenv("TEST_WAREHOUSE_URL")
pytestmark = pytest.mark.skipif(not WH, reason="TEST_WAREHOUSE_URL not set")

RAW_SCHEMA = "key string, value string, topic string, partition int, offset long, timestamp timestamp"
TOPIC = "app.product_events"
NOW = datetime(2026, 11, 30, 15, 0, tzinfo=UTC)


def ev(event_id, ts, account="ACC-0001", etype="login"):
    return json.dumps(
        {
            "event_id": event_id,
            "schema_version": 1,
            "account_id": account,
            "user_id": f"{account}-U1",
            "event_type": etype,
            "feature": None,
            "event_ts": ts,
            "properties": {"client": "web"},
        }
    )


def raw(spark, records):
    """records: [(value, partition, offset)] or [(topic, key, value, partition, offset)]"""
    rows = []
    for r in records:
        topic, key, value, part, off = (TOPIC, None, *r) if len(r) == 3 else r
        rows.append((key, value, topic, part, off, NOW))
    return spark.createDataFrame(rows, RAW_SCHEMA)


def wh(sql):
    with psycopg.connect(WH) as con:
        return con.execute(sql).fetchall()


@pytest.fixture()
def env(spark, tmp_path):
    with psycopg.connect(WH, autocommit=True) as con:
        con.execute("DROP SCHEMA IF EXISTS realtime CASCADE")
        con.execute("DROP SCHEMA IF EXISTS ops CASCADE")
    os.environ.update(
        TABLE_FORMAT="parquet",
        LAKEHOUSE_PATH=str(tmp_path / "lake"),
        CHECKPOINT_PATH=str(tmp_path / "ck"),
        WAREHOUSE_URL=WH,
        ALERTS_TOPIC="",
        DLQ_TOPIC="",
        CDC_DLQ_TOPIC="",
        USAGE_WINDOW="5 minutes",
        EVENT_WATERMARK="10 minutes",
    )
    from pipeline.config import Config
    from pipeline.ops.warehouse import Warehouse
    from pipeline.spark.lakehouse import Lakehouse

    cfg = Config()
    w = Warehouse(WH)
    w.ensure_schema()
    return {"cfg": cfg, "lake": Lakehouse(spark, cfg), "wh": w, "tmp": tmp_path}


def gold_window(lake, account, start):
    rows = (
        lake.read("gold", "account_usage_5min")
        .where(f"account_id = '{account}' AND window_start = timestamp'{start}'")
        .collect()
    )
    return rows[0].events if rows else 0


# --------------------------------------------------------------------------- 1. very late data
def test_very_late_event_corrects_gold_but_not_watermarked_rate(spark, env):
    from pipeline.spark.streaming_app import start

    src = env["tmp"] / "src"
    src.mkdir()
    on_time = [ev("a1", "2026-11-30T12:00:10Z"), ev("a2", "2026-11-30T12:02:10Z"), ev("a3", "2026-11-30T12:04:10Z")]
    later = [ev(f"b{i}", f"2026-11-30T15:0{i}:00Z") for i in range(3)]  # moves the watermark to ~14:52
    nudge = [ev("c1", "2026-11-30T15:03:00Z")]  # next batch: the 12:xx windows are finalized and evicted
    late = [ev("late1", "2026-11-30T12:02:30Z")]  # 3 hours late, arrives after its window was finalized
    # Spark only drops a late row once its window state is gone; while the window is still open it is
    # counted. So the late event must arrive at least one micro-batch after the watermark passed it.
    for name, values, first in (("a", on_time + later, 0), ("b", nudge, 50), ("c", late, 100)):
        with (src / f"{name}.json").open("w") as f:
            for i, v in enumerate(values):
                f.write(json.dumps(kafka_record(TOPIC, None, v, 0, first + i, NOW.isoformat())) + "\n")
        time.sleep(1.1)  # distinct file times, so each file becomes its own micro-batch

    _, qs = start(env["cfg"], "files", str(src), once=True, spark=spark, warehouse=False)
    for q in qs:
        q.awaitTermination()
    lake = env["lake"]
    dropped = sum(s.get("numRowsDroppedByWatermark", 0) for p in qs[1].recentProgress for s in p["stateOperators"])
    assert dropped == 1

    # exact path: the late event is in silver and its 12:00 window now has 4 events
    assert lake.read("silver", "product_events").where("event_id = 'late1'").count() == 1
    assert gold_window(lake, "ACC-0001", "2026-11-30 12:00:00") == 4

    # low-latency path: the watermark dropped the late event, so the 12:02 minute still shows 1
    rate = {r.minute_start: r.events for r in lake.read("gold", "event_rate_1min").collect()}
    assert rate.get(datetime(2026, 11, 30, 12, 2)) == 1


def test_late_event_updates_warehouse_window(spark, env):
    from pipeline.spark.processing import EventsProcessor

    p = EventsProcessor(env["lake"], env["wh"], env["cfg"])
    p.foreach_batch(raw(spark, [(ev("a1", "2026-11-30T12:00:10Z"), 0, 0), (ev("b1", "2026-11-30T15:00:00Z"), 0, 1)]), 0)
    p.foreach_batch(raw(spark, [(ev("late1", "2026-11-30T12:03:00Z"), 0, 2)]), 1)
    got = wh(
        "SELECT events FROM realtime.account_usage_5min "
        "WHERE account_id = 'ACC-0001' AND window_start = '2026-11-30 12:00:00+00'"
    )
    assert got == [(2,)]


# --------------------------------------------------------------------------- 2. crash mid-batch
def test_crash_between_lake_and_warehouse_then_retry_is_exact(spark, env):
    from pipeline.spark.processing import EventsProcessor

    class FlakyWarehouse:
        def __init__(self, real):
            self.real, self.fail_next = real, True

        def upsert(self, *a, **kw):
            if self.fail_next:
                self.fail_next = False
                raise ConnectionError("warehouse unavailable (simulated)")
            return self.real.upsert(*a, **kw)

        def __getattr__(self, name):
            return getattr(self.real, name)

    p = EventsProcessor(env["lake"], FlakyWarehouse(env["wh"]), env["cfg"])
    batch = raw(spark, [(ev(f"e{i}", f"2026-11-30T12:0{i}:00Z"), 0, i) for i in range(5)])
    with pytest.raises(ConnectionError):
        p.foreach_batch(batch, 0)  # lake already written, warehouse not
    p.foreach_batch(batch, 0)  # Spark re-runs the uncommitted batch from its checkpoint

    lake = env["lake"]
    assert lake.read("bronze", "product_events_raw").count() == 5
    assert lake.read("silver", "product_events").count() == 5
    assert lake.read("gold", "account_usage_5min").agg({"events": "sum"}).first()[0] == 5
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min") == [(5,)]


# --------------------------------------------------------------------------- 3. late duplicate
def test_duplicate_two_batches_later_at_new_offset_counted_once(spark, env):
    from pipeline.spark.processing import EventsProcessor

    p = EventsProcessor(env["lake"], env["wh"], env["cfg"])
    p.foreach_batch(raw(spark, [(ev("dup", "2026-11-30T12:01:00Z"), 0, 0)]), 0)
    p.foreach_batch(raw(spark, [(ev("x", "2026-11-30T12:06:00Z"), 1, 0)]), 1)
    p.foreach_batch(raw(spark, [(ev("dup", "2026-11-30T12:01:00Z"), 2, 7)]), 2)  # producer retry

    lake = env["lake"]
    assert lake.read("bronze", "product_events_raw").count() == 3  # bronze keeps every delivery
    assert lake.read("silver", "product_events").count() == 2  # silver keeps each event once
    assert gold_window(lake, "ACC-0001", "2026-11-30 12:00:00") == 1
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min") == [(2,)]


# --------------------------------------------------------------------------- 4. CDC ordering
def test_cdc_stale_change_in_later_batch_and_no_resurrection(spark, env):
    from pipeline.spark.processing import CDCProcessor

    t = "oltp.app.support_tickets"
    row = {
        "ticket_id": "T1",
        "account_id": "ACC-0001",
        "priority": "P1",
        "status": "open",
        "created_at": "2026-11-30T10:00:00Z",
        "first_response_at": None,
        "resolved_at": None,
        "updated_at": "2026-11-30T10:00:00Z",
    }
    responded = dict(row, status="responded", first_response_at="2026-11-30T10:40:00Z")
    t2 = dict(row, ticket_id="T2")
    p = CDCProcessor(env["lake"], env["wh"], env["cfg"])
    p.foreach_batch(raw(spark, [(t, "T1", envelope("u", row, responded, 300), 0, 0)]), 0)
    p.foreach_batch(raw(spark, [(t, "T1", envelope("u", row, dict(row, status="stale"), 200), 0, 1)]), 1)
    p.foreach_batch(
        raw(spark, [(t, "T2", envelope("c", None, t2, 310), 0, 2), (t, "T2", envelope("d", t2, None, 400), 0, 3)]), 2
    )
    p.foreach_batch(raw(spark, [(t, "T2", envelope("u", t2, dict(t2, status="zombie"), 350), 0, 4)]), 3)

    cur = {r.ticket_id: r for r in env["lake"].read("silver", "support_tickets_current").collect()}
    assert cur["T1"].status == "responded" and cur["T1"]._lsn == 300
    assert cur["T2"]._is_deleted and cur["T2"]._lsn == 400
    w = dict(
        (k, (s, d)) for k, s, d in wh("SELECT ticket_id, status, _is_deleted FROM realtime.support_tickets_current")
    )
    assert w["T1"] == ("responded", False)
    assert w["T2"][1] is True


# --------------------------------------------------------------------------- 5. backfill
def test_backfill_rebuilds_wiped_gold_and_warehouse_from_bronze(spark, env):
    from pipeline.batch.replay import replay
    from pipeline.spark.processing import EventsProcessor

    p = EventsProcessor(env["lake"], env["wh"], env["cfg"])
    for b in range(3):
        recs = [
            (ev(f"e{b}-{i}", f"2026-11-30T12:{b * 10 + i:02d}:00Z", f"ACC-000{i % 3 + 1}"), 0, b * 10 + i)
            for i in range(6)
        ]
        p.foreach_batch(raw(spark, recs), b)
    before = wh("SELECT account_id, window_start, events FROM realtime.account_usage_5min ORDER BY 1, 2")

    # simulate a bad deploy that corrupted the outputs
    shutil.rmtree(Path(env["lake"].name("gold", "account_usage_5min")))
    with psycopg.connect(WH, autocommit=True) as con:
        con.execute("TRUNCATE realtime.account_usage_5min")

    replay(spark, env["cfg"], "events")
    after = wh("SELECT account_id, window_start, events FROM realtime.account_usage_5min ORDER BY 1, 2")
    assert after == before and sum(r[2] for r in after) == 18
    replay(spark, env["cfg"], "events")  # running the backfill twice changes nothing
    assert wh("SELECT account_id, window_start, events FROM realtime.account_usage_5min ORDER BY 1, 2") == before
