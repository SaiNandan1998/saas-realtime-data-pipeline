"""Governance: PII pseudonymization, right to be forgotten, retention, and classification-as-code."""

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
import yaml
from pyspark.sql import functions as F
from test_edge_cases import ev, raw, wh

from pipeline.spark import transforms as tr

WH = os.getenv("TEST_WAREHOUSE_URL")
ROOT = Path(__file__).resolve().parents[1]


def test_user_id_is_pseudonymized_with_a_key(spark):
    from test_transforms import bronze

    valid, _ = tr.parse_events(bronze(spark, [ev("a", "2026-11-30T12:00:00Z"), ev("b", "2026-11-30T12:01:00Z")]), "k1")
    rows = valid.collect()
    assert "user_id" not in valid.columns
    assert len(rows[0].user_hash) == 64 and rows[0].user_hash == rows[1].user_hash  # stable: distinct counts work
    other_key, _ = tr.parse_events(bronze(spark, [ev("a", "2026-11-30T12:00:00Z")]), "k2")
    assert other_key.first().user_hash != rows[0].user_hash  # without the key, the hash can't be recomputed


# --------------------------------------------------------------------------- warehouse-backed tests
needs_wh = pytest.mark.skipif(not WH, reason="TEST_WAREHOUSE_URL not set")


@pytest.fixture()
def env(spark, tmp_path, monkeypatch):
    with psycopg.connect(WH, autocommit=True) as con:
        con.execute("DROP SCHEMA IF EXISTS realtime CASCADE")
        con.execute("DROP SCHEMA IF EXISTS ops CASCADE")
    for k, v in dict(
        TABLE_FORMAT="parquet",
        LAKEHOUSE_PATH=str(tmp_path / "lake"),
        CHECKPOINT_PATH=str(tmp_path / "ck"),
        WAREHOUSE_URL=WH,
        ALERTS_TOPIC="",
        DLQ_TOPIC="",
        CDC_DLQ_TOPIC="",
        PII_HASH_KEY="test-key",
    ).items():
        monkeypatch.setenv(k, v)
    from pipeline.config import Config
    from pipeline.ops.warehouse import Warehouse
    from pipeline.spark.lakehouse import Lakehouse

    cfg = Config()
    Warehouse(WH).ensure_schema()
    return {"cfg": cfg, "lake": Lakehouse(spark, cfg), "wh": Warehouse(WH)}


def _ev(event_id, ts, user):
    e = json.loads(ev(event_id, ts))
    e["user_id"] = user
    return json.dumps(e)


@needs_wh
def test_right_to_be_forgotten_erases_everywhere(spark, env):
    from pipeline.batch.forget_user import forget_user
    from pipeline.batch.replay import replay
    from pipeline.spark.processing import EventsProcessor

    p = EventsProcessor(env["lake"], env["wh"], env["cfg"])
    gone, stays = "ACC-0001-U007", "ACC-0001-U001"
    broken = json.dumps({"event_id": "bad", "user_id": gone, "account_id": "ACC-0001"})  # DLQ'd, still has PII
    p.foreach_batch(
        raw(
            spark,
            [
                (_ev("a1", "2026-11-30T12:00:00Z", gone), 0, 0),  # 12:00 window: both users
                (_ev("a2", "2026-11-30T12:01:00Z", stays), 0, 1),
                (_ev("b1", "2026-11-30T12:06:00Z", gone), 0, 2),  # 12:05 window: only the erased user
                (_ev("b2", "2026-11-30T12:07:00Z", gone), 0, 3),
                (broken, 0, 4),
            ],
        ),
        0,
    )
    assert wh("SELECT count(*) FROM realtime.account_usage_5min") == [(2,)]

    out = forget_user(spark, env["cfg"], gone, "DSR-TEST-1")
    assert (out["rows_bronze"], out["rows_silver"], out["rows_dlq"]) == (4, 3, 1)
    assert (out["windows_recomputed"], out["windows_removed"]) == (1, 1)

    lake = env["lake"]
    assert lake.read("bronze", "product_events_raw").where(F.col("payload").contains(gone)).count() == 0
    assert lake.read("silver", "product_events_dlq").where(F.col("payload").contains(gone)).count() == 0
    assert lake.read("silver", "product_events").count() == 1
    # aggregates no longer reflect the user: their solo window is gone, the shared one is recounted
    assert wh("SELECT window_start::time::text, events, active_users FROM realtime.account_usage_5min") == [
        ("12:00:00", 1, 1)
    ]
    # the audit trail proves the erasure without re-identifying the person
    log = wh("SELECT request_id, user_hash FROM ops.erasure_log")
    assert log[0][0] == "DSR-TEST-1" and len(log[0][1]) == 64
    dump = json.dumps(wh("SELECT * FROM ops.erasure_log"), default=str)
    assert gone not in dump

    # a later replay/backfill can't resurrect the user (their raw records are gone from bronze)
    replay(spark, env["cfg"], "events")
    assert lake.read("silver", "product_events").count() == 1
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min") == [(1,)]

    again = forget_user(spark, env["cfg"], gone, "DSR-TEST-1")  # idempotent
    assert again["rows_bronze"] == again["rows_silver"] == 0


@needs_wh
def test_retention_removes_old_raw_data_only(spark, env):
    from pipeline.batch.maintenance import apply_retention
    from pipeline.spark.processing import EventsProcessor

    p = EventsProcessor(env["lake"], env["wh"], env["cfg"])
    p.foreach_batch(raw(spark, [(ev("a", "2026-11-30T12:00:00Z"), 0, 0), ('{"bad": ', 0, 1)]), 0)
    now = datetime.now(UTC)
    assert set(apply_retention(env["lake"], env["cfg"], now).values()) == {0}  # nothing is old yet
    later = apply_retention(env["lake"], env["cfg"], now + timedelta(days=31))
    assert later["bronze.product_events_raw"] == 2 and later["silver.product_events_dlq"] == 1
    assert env["lake"].read("silver", "product_events").count() == 1  # pseudonymized silver is kept
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min") == [(1,)]


@needs_wh
def test_every_warehouse_column_is_classified_and_no_pii_lands_there(env):
    spec = yaml.safe_load((ROOT / "governance" / "data_classification.yaml").read_text())
    levels = set(spec["levels"])
    cols = wh(
        "SELECT table_schema || '.' || table_name, column_name FROM information_schema.columns "
        "WHERE table_schema IN ('realtime', 'ops')"
    )
    missing = [f"{t}.{c}" for t, c in cols if c not in spec["warehouse"].get(t, {}).get("columns", {})]
    assert not missing, f"unclassified warehouse columns: {missing}"
    for t, meta in {**spec["warehouse"], **spec["lake"]}.items():
        assert meta.get("owner") and meta.get("retention"), f"{t} needs an owner and a retention"
        assert set(meta["columns"].values()) <= levels, t
    wh_levels = {lvl for meta in spec["warehouse"].values() for lvl in meta["columns"].values()}
    assert not wh_levels & {"pii", "restricted"}, "direct identifiers or raw payloads must not reach the warehouse"


def test_lake_silver_columns_are_classified(spark):
    from test_transforms import bronze

    spec = yaml.safe_load((ROOT / "governance" / "data_classification.yaml").read_text())
    valid, dlq = tr.parse_events(bronze(spark, [ev("a", "2026-11-30T12:00:00Z")]))
    assert set(valid.columns) == set(spec["lake"]["silver.product_events"]["columns"])
    assert set(dlq.columns) == set(spec["lake"]["silver.product_events_dlq"]["columns"])
