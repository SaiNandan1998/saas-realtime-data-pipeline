"""Publishes gold/current tables and operational metrics to the Postgres warehouse.

Writes are idempotent upserts (INSERT ... ON CONFLICT), optionally guarded by a version column so a
replayed or out-of-order change can never overwrite newer data."""

from __future__ import annotations

from collections.abc import Iterable, Sequence

import psycopg

DDL = """
CREATE SCHEMA IF NOT EXISTS realtime;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS realtime.account_usage_5min (
    account_id text, window_start timestamptz, window_end timestamptz, events bigint, active_users bigint,
    api_calls bigint, logins bigint, exports bigint, last_event_ts timestamptz, computed_at timestamptz,
    PRIMARY KEY (account_id, window_start));

CREATE TABLE IF NOT EXISTS realtime.sla_breaches (
    ticket_id text PRIMARY KEY, account_id text, plan_name text, priority text, created_at timestamptz,
    first_response_at timestamptz, response_minutes numeric, target_minutes int, minutes_over numeric,
    detected_at timestamptz);

CREATE TABLE IF NOT EXISTS realtime.accounts_current (
    account_id text PRIMARY KEY, account_name text, segment text, region text, created_at timestamptz,
    _op text, _is_deleted boolean, _lsn bigint, _source_ts timestamptz);
CREATE TABLE IF NOT EXISTS realtime.subscriptions_current (
    subscription_id text PRIMARY KEY, account_id text, plan_name text, seats int, mrr numeric(12,2), status text,
    started_at timestamptz, updated_at timestamptz, _op text, _is_deleted boolean, _lsn bigint, _source_ts timestamptz);
CREATE TABLE IF NOT EXISTS realtime.invoices_current (
    invoice_id text PRIMARY KEY, account_id text, amount numeric(12,2), status text, issued_at timestamptz,
    paid_at timestamptz, updated_at timestamptz, _op text, _is_deleted boolean, _lsn bigint, _source_ts timestamptz);
CREATE TABLE IF NOT EXISTS realtime.support_tickets_current (
    ticket_id text PRIMARY KEY, account_id text, priority text, status text, created_at timestamptz,
    first_response_at timestamptz, resolved_at timestamptz, updated_at timestamptz,
    _op text, _is_deleted boolean, _lsn bigint, _source_ts timestamptz);

CREATE TABLE IF NOT EXISTS ops.batch_log (
    query text, batch_id bigint, rows_in bigint, rows_valid bigint, rows_dlq bigint, rows_new bigint,
    duration_ms bigint, logged_at timestamptz DEFAULT now(), PRIMARY KEY (query, batch_id));
CREATE TABLE IF NOT EXISTS ops.stream_progress (
    query text, run_id text, batch_id bigint, num_input_rows bigint, input_rows_per_sec double precision,
    processed_rows_per_sec double precision, trigger_ms bigint, watermark text, event_ts timestamptz,
    PRIMARY KEY (run_id, batch_id));
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id text, check_name text, passed boolean, observed text, expected text, checked_at timestamptz DEFAULT now(),
    PRIMARY KEY (run_id, check_name));
"""


class Warehouse:
    def __init__(self, url: str):
        self.url = url

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(self.url, autocommit=False)

    def ensure_schema(self) -> None:
        with self.connect() as con:
            con.execute(DDL)
            con.commit()

    def upsert(
        self,
        table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence],
        keys: Sequence[str],
        version_col: str | None = None,
    ) -> int:
        rows = list(rows)
        if not rows:
            return 0
        cols = ", ".join(columns)
        ph = ", ".join(["%s"] * len(columns))
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in keys)
        guard = f" WHERE EXCLUDED.{version_col} >= {table}.{version_col}" if version_col else ""
        sql = (
            f"INSERT INTO {table} ({cols}) VALUES ({ph}) ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {updates}{guard}"
        )
        with self.connect() as con, con.cursor() as cur:
            cur.executemany(sql, rows)
            con.commit()
        return len(rows)

    def replace(self, table: str, columns: Sequence[str], rows: Iterable[Sequence]) -> int:
        """Replace a small table's contents in one transaction (readers never see it empty)."""
        rows = list(rows)
        with self.connect() as con, con.cursor() as cur:
            cur.execute(f"DELETE FROM {table}")
            if rows:
                cur.executemany(
                    f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})", rows
                )
            con.commit()
        return len(rows)

    def log_batch(self, query: str, batch_id: int, **metrics) -> None:
        cols = ["query", "batch_id", *metrics]
        self.upsert("ops.batch_log", cols, [[query, batch_id, *metrics.values()]], ["query", "batch_id"])
