import json
from datetime import UTC, datetime

from pyspark.sql import functions as F

from debezium import envelope
from pipeline.spark import transforms as tr


def bronze(spark, payloads, topic="app.product_events"):
    rows = [(None, p, topic, 0, i, datetime(2026, 11, 30, tzinfo=UTC)) for i, p in enumerate(payloads)]
    raw = spark.createDataFrame(
        rows, "key string, value string, topic string, partition int, offset long, timestamp timestamp"
    )
    return tr.to_bronze(raw)


def ev(event_id="e1", **kw):
    e = {
        "event_id": event_id,
        "schema_version": 1,
        "account_id": "ACC-0001",
        "user_id": "U1",
        "event_type": "login",
        "feature": None,
        "event_ts": "2026-11-30T10:02:00.000Z",
        "properties": {"client": "web"},
    }
    e.update(kw)
    return json.dumps(e)


def test_parse_routes_bad_records_to_dlq_with_reason(spark):
    bad_json = '{"event_id": "x", "account_id": '
    no_acct = json.dumps({k: v for k, v in json.loads(ev("e2")).items() if k != "account_id"})
    valid, dlq = tr.parse_events(
        bronze(
            spark,
            [
                ev(),
                bad_json,
                no_acct,
                ev("e3", event_ts="yesterday"),
                ev("e4", schema_version=99),
                ev("e5", event_type="hack"),
            ],
        )
    )
    assert [r.event_id for r in valid.collect()] == ["e1"]
    reasons = sorted(r.dlq_reason for r in dlq.collect())
    assert reasons == [
        "invalid_event_ts",
        "missing_account_id",
        "unknown_event_type",
        "unparseable_json",
        "unsupported_schema_version",
    ]


def test_dedup_keeps_first_offset(spark):
    valid, _ = tr.parse_events(bronze(spark, [ev("e1"), ev("e1"), ev("e2")]))
    out = tr.dedup_events(valid).orderBy("event_id").collect()
    assert [(r.event_id, r.kafka_offset) for r in out] == [("e1", 0), ("e2", 2)]


def test_usage_windows_and_affected_keys(spark):
    valid, _ = tr.parse_events(
        bronze(
            spark,
            [
                ev("a", event_ts="2026-11-30T10:01:00Z", user_id="U1"),
                ev("b", event_ts="2026-11-30T10:04:59Z", user_id="U2", event_type="api_call"),
                ev("c", event_ts="2026-11-30T10:05:00Z", user_id="U1"),
            ],
        )
    )
    g = {r.window_start.strftime("%H:%M"): r for r in tr.usage_windows(valid).collect()}
    assert g["10:00"].events == 2 and g["10:00"].active_users == 2 and g["10:00"].api_calls == 1
    assert g["10:05"].events == 1
    assert tr.affected_window_keys(valid).count() == 2


def test_cdc_parse_and_latest_per_key_handles_out_of_order_and_deletes(spark):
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
    payloads = [
        envelope("c", None, row, lsn=100),
        envelope("u", row, responded, lsn=300),
        envelope("u", row, dict(row, status="stale"), lsn=200),  # older change arriving late
        envelope("c", None, t2, lsn=150),
        envelope("d", t2, None, lsn=400),
    ]
    changes = tr.parse_cdc(bronze(spark, payloads, "oltp.app.support_tickets"), "support_tickets")
    latest = {r.ticket_id: r for r in tr.latest_per_key(changes, "ticket_id").collect()}
    assert latest["T1"].status == "responded" and latest["T1"]._lsn == 300
    assert latest["T2"]._is_deleted and latest["T2"]._op == "d"
    assert latest["T1"].first_response_at == datetime(2026, 11, 30, 10, 40)


def test_sla_breach_uses_plan_and_priority_targets(spark):
    tickets = spark.createDataFrame(
        [
            ("T1", "A1", "P1", datetime(2026, 11, 30, 10, 0), datetime(2026, 11, 30, 10, 20), False),  # 20m > 15m
            ("T2", "A2", "P1", datetime(2026, 11, 30, 10, 0), datetime(2026, 11, 30, 10, 20), False),  # 20m < 30m
            ("T3", "A1", "P2", datetime(2026, 11, 30, 10, 0), None, False),  # no response yet
            ("T4", "A1", "P1", datetime(2026, 11, 30, 10, 0), datetime(2026, 11, 30, 11, 0), True),
        ],  # deleted
        "ticket_id string, account_id string, priority string, created_at timestamp, first_response_at timestamp, "
        "_is_deleted boolean",
    )
    subs = spark.createDataFrame(
        [("A1", "Enterprise", False), ("A2", "Growth", False)],
        "account_id string, plan_name string, _is_deleted boolean",
    )
    out = tr.sla_breaches(tickets, subs).collect()
    assert [(r.ticket_id, r.target_minutes, r.minutes_over) for r in out] == [("T1", 15, 5.0)]


def test_sla_target_expr_covers_all_combinations(spark):
    from pipeline.config import SLA_TARGET_MINUTES

    df = spark.createDataFrame([(p, q) for p, q in SLA_TARGET_MINUTES], "plan string, prio string")
    got = {
        (r.plan, r.prio): r.t
        for r in df.select("plan", "prio", tr.sla_target_expr(F.col("plan"), F.col("prio")).alias("t")).collect()
    }
    assert got == SLA_TARGET_MINUTES


def test_producer_can_send_only_malformed_messages_for_dlq_drills():
    from pipeline.producers.events_producer import build_events

    messages, manifest, valid = build_events(50, 404, datetime(2026, 11, 30, tzinfo=UTC), ["ACC-0001"], bad_rate=1.0)
    assert valid == [] and manifest.malformed == 50 and len(messages) >= 50
