"""Operations: failure localisation + alerting, DLQ for events and CDC, DLQ redrive, schema drift,
corrupted encodings and volume anomalies. Each test drives the real processing code."""

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg
import pytest
from test_edge_cases import NOW, RAW_SCHEMA, TOPIC, ev, raw, wh

from debezium import envelope

WH = os.getenv("TEST_WAREHOUSE_URL")
pytestmark = pytest.mark.skipif(not WH, reason="TEST_WAREHOUSE_URL not set")


@pytest.fixture()
def receiver(monkeypatch):
    """A local webhook endpoint standing in for Slack / PagerDuty."""
    got: list[dict] = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            got.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setenv("ALERT_WEBHOOK_URL", f"http://127.0.0.1:{srv.server_port}/")
    monkeypatch.setenv("ALERT_COOLDOWN_MINUTES", "15")
    yield got
    srv.shutdown()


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
        INCIDENT_LOG_PATH=str(tmp_path / "incidents.jsonl"),
    ).items():
        monkeypatch.setenv(k, v)
    from pipeline.config import Config
    from pipeline.ops.warehouse import Warehouse
    from pipeline.spark.lakehouse import Lakehouse

    cfg = Config()
    w = Warehouse(WH)
    w.ensure_schema()
    return {"cfg": cfg, "lake": Lakehouse(spark, cfg), "wh": w, "tmp": tmp_path}


# --------------------------------------------------------------------------- failure localisation
def test_failure_records_exact_stage_and_alerts(spark, env, receiver):
    from pipeline.spark.processing import EventsProcessor

    class BrokenPublish:
        def __init__(self, real):
            self.real = real

        def upsert(self, table, *a, **kw):
            if table == "realtime.account_usage_5min":
                raise TimeoutError("statement timeout publishing usage windows (simulated)")
            return self.real.upsert(table, *a, **kw)

        def __getattr__(self, name):
            return getattr(self.real, name)

    p = EventsProcessor(env["lake"], BrokenPublish(env["wh"]), env["cfg"])
    with pytest.raises(TimeoutError):
        p.foreach_batch(raw(spark, [(ev("e1", "2026-11-30T12:00:00Z"), 0, 0)]), 7)

    inc = wh("SELECT query, batch_id, stage, error_class FROM ops.pipeline_incidents")
    assert inc == [("events", 7, "warehouse_publish", "TimeoutError")]  # recorded once, at the failing stage
    assert len(receiver) == 1 and "warehouse_publish" in receiver[0]["title"]
    assert receiver[0]["severity"] == "critical"
    # everything before the failing stage is done and stays correct on retry
    assert env["lake"].read("silver", "product_events").count() == 1


def test_warehouse_down_incident_falls_back_to_file_and_still_alerts(spark, env, receiver):
    from pipeline.ops.warehouse import Warehouse
    from pipeline.spark.processing import EventsProcessor

    dead = Warehouse("postgresql://postgres:postgres@127.0.0.1:1/nowhere?connect_timeout=2")
    p = EventsProcessor(env["lake"], dead, env["cfg"])
    with pytest.raises(psycopg.OperationalError):
        p.foreach_batch(raw(spark, [(ev("e1", "2026-11-30T12:00:00Z"), 0, 0)]), 3)
    rows = [json.loads(line) for line in (env["tmp"] / "incidents.jsonl").read_text().splitlines()]
    assert rows[0]["stage"] == "warehouse_publish" and rows[0]["batch_id"] == 3
    assert len(receiver) == 1  # the alert doesn't depend on the warehouse that failed


def test_alert_cooldown_suppresses_repeats(env, receiver):
    from pipeline.ops.alerting import send_alert

    assert send_alert("Kafka broker down", "redpanda-2 unreachable", wh=env["wh"])
    assert not send_alert("Kafka broker down", "still unreachable", wh=env["wh"])
    assert len(receiver) == 1
    assert wh("SELECT suppressed FROM ops.alerts ORDER BY created_at") == [(False,), (True,)]


# --------------------------------------------------------------------------- DLQ
def test_cdc_bad_messages_are_dead_lettered_with_reasons(spark, env):
    from pipeline.spark.processing import CDCProcessor

    t = "oltp.app.support_tickets"
    good = {
        "ticket_id": "T1",
        "account_id": "ACC-0001",
        "priority": "P1",
        "status": "open",
        "created_at": "2026-11-30T10:00:00Z",
        "first_response_at": None,
        "resolved_at": None,
        "updated_at": "2026-11-30T10:00:00Z",
    }
    no_lsn = json.loads(envelope("u", good, dict(good, status="responded"), 10))
    no_lsn["source"].pop("lsn")
    recs = [
        (t, "T1", envelope("c", None, good, 5), 0, 0),
        (t, "T9", '{"op": "c", "after": {"ticket_id": ', 0, 1),  # truncated JSON
        (t, "T1", json.dumps(no_lsn), 0, 2),  # can't be ordered safely
        (t, "T2", envelope("x", None, dict(good, ticket_id="T2"), 11), 0, 3),  # unknown op
        (t, None, envelope("c", None, dict(good, ticket_id=None), 12), 0, 4),  # no primary key
        (t, "T3", envelope("c", None, dict(good, ticket_id="T3"), 13).replace("open", "op�n"), 0, 5),
        (t, "T1", None, 0, 6),  # tombstone: ignored, not an error
    ]
    from pipeline.spark.transforms import to_bronze

    stats = CDCProcessor(env["lake"], env["wh"], env["cfg"]).process_bronze(to_bronze(raw(spark, recs)), 0)
    assert stats["support_tickets"] == 1 and stats["dlq"] == 5
    reasons = sorted(r.dlq_reason for r in env["lake"].read("silver", "cdc_dlq").collect())
    assert reasons == [
        "invalid_encoding",
        "missing_lsn",
        "missing_primary_key",
        "unknown_op",
        "unparseable_json",
    ]
    assert wh("SELECT count(*) FROM ops.dlq_records WHERE source = 'cdc' AND status = 'open'") == [(5,)]
    assert wh("SELECT rows_dlq FROM ops.batch_log WHERE query = 'cdc'") == [(5,)]
    # the good change still landed, with its LSN
    assert wh("SELECT ticket_id, _lsn FROM realtime.support_tickets_current") == [("T1", 5)]


def test_invalid_utf8_event_goes_to_dlq(spark, env):
    from pipeline.spark.processing import EventsProcessor

    bad_bytes = ev("e2", "2026-11-30T12:01:00Z").encode().replace(b"login", b"log\xffin")
    df = spark.createDataFrame(
        [
            (None, bytearray(bad_bytes), TOPIC, 0, 1, NOW),
            (None, bytearray(ev("e1", "2026-11-30T12:00:00Z").encode()), TOPIC, 0, 0, NOW),
        ],
        RAW_SCHEMA.replace("value string", "value binary"),
    )
    EventsProcessor(env["lake"], env["wh"], env["cfg"]).foreach_batch(df, 0)
    assert [r.dlq_reason for r in env["lake"].read("silver", "product_events_dlq").collect()] == ["invalid_encoding"]
    assert env["lake"].read("silver", "product_events").count() == 1


def test_dlq_redrive_after_parser_fix(spark, env, monkeypatch):
    from pipeline.batch.dlq_redrive import redrive
    from pipeline.spark import transforms as tr
    from pipeline.spark.processing import EventsProcessor

    p = EventsProcessor(env["lake"], env["wh"], env["cfg"])
    p.foreach_batch(
        raw(
            spark,
            [
                (ev("ok", "2026-11-30T12:00:00Z"), 0, 0),
                (ev("w1", "2026-11-30T12:01:00Z", etype="webhook_sent"), 0, 1),  # new type, not deployed yet
                (ev("w2", "2026-11-30T12:02:00Z", etype="webhook_sent"), 0, 2),
                ('{"event_id": "broken", ', 0, 3),
            ],
        ),
        0,
    )
    assert env["lake"].read("silver", "product_events_dlq").count() == 3

    before_fix = redrive(spark, env["cfg"], "events", dry_run=True)["events"]
    assert before_fix["recovered"] == 0 and before_fix["still_failing"]["unknown_event_type"] == 2

    monkeypatch.setattr(tr, "EVENT_TYPES", [*tr.EVENT_TYPES, "webhook_sent"])  # the "fix" is deployed
    out = redrive(spark, env["cfg"], "events")["events"]
    assert out == {"attempted": 3, "recovered": 2, "still_failing": {"unparseable_json": 1}}
    assert env["lake"].read("silver", "product_events").count() == 3
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min") == [(3,)]
    assert dict(wh("SELECT status, count(*) FROM ops.dlq_records GROUP BY 1")) == {"recovered": 2, "open": 1}

    again = redrive(spark, env["cfg"], "events")["events"]  # recovered records are not retried
    assert again["attempted"] == 1 and again["recovered"] == 0
    assert wh("SELECT sum(events) FROM realtime.account_usage_5min") == [(3,)]  # no double count


# --------------------------------------------------------------------------- schema drift
def test_schema_drift_detected_and_alerted_once(spark, env, receiver):
    from pipeline.spark.processing import CDCProcessor

    t = "oltp.app.accounts"
    row = {
        "account_id": "ACC-0001",
        "account_name": "Apex",
        "segment": "SMB",
        "region": "NA",
        "created_at": "2026-01-01T00:00:00Z",
    }
    p = CDCProcessor(env["lake"], env["wh"], env["cfg"])
    p.foreach_batch(raw(spark, [(t, "ACC-0001", envelope("c", None, row, 1), 0, 0)]), 0)
    assert receiver == []  # no drift on the known schema
    drifted = dict(row, website="apex.io")  # upstream added a column
    for b in (1, 2):
        p.foreach_batch(raw(spark, [(t, "ACC-0001", envelope("u", row, drifted, 1 + b), 0, b)]), b)
    assert wh("SELECT table_name, column_name, change FROM ops.schema_drift") == [("accounts", "website", "added")]
    assert [a["title"] for a in receiver] == ["Schema drift in accounts: column 'website' added"]
    # the known columns kept flowing
    assert wh("SELECT _lsn FROM realtime.accounts_current") == [(3,)]


# --------------------------------------------------------------------------- volume anomalies
def test_volume_anomaly_scoring():
    from pipeline.ops.anomaly import assess_volume

    history = [100, 96, 104, 99, 101, 250, 98, 103, 97, 102, 100, 95]  # one past spike
    assert not assess_volume(108, history).anomalous
    assert assess_volume(0, history).reason == "drop to zero"
    assert assess_volume(900, history).reason == "spike"
    assert assess_volume(20, history).reason == "drop"
    assert assess_volume(5000, history[:5]).reason.startswith("insufficient history")


def test_volume_check_reads_batch_log(env):
    from pipeline.ops.anomaly import check_warehouse_volume

    with psycopg.connect(WH, autocommit=True) as con:
        for i in range(14, 0, -1):  # 13 normal buckets, then a 10x spike in the last complete one
            n = 1000 if i == 1 else 100
            con.execute(
                "INSERT INTO ops.batch_log (query, batch_id, rows_in, logged_at) "
                "VALUES ('events', %s, %s, date_bin('5 minutes', now(), TIMESTAMPTZ '2000-01-01') "
                "- make_interval(mins => 5 * %s) + interval '1 minute')",
                [i, n, i],
            )
    v = check_warehouse_volume(env["wh"])
    assert v.anomalous and v.reason == "spike" and v.current == 1000
