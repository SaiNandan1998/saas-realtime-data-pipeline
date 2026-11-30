"""Print a short summary of what the pipeline landed in the warehouse (works for local Postgres or Neon)."""

from __future__ import annotations

import psycopg

from pipeline.config import Config

SQL = """
SELECT 'events (exactly-once)', coalesce(sum(events), 0)::text FROM realtime.account_usage_5min
UNION ALL SELECT 'usage windows', count(*)::text FROM realtime.account_usage_5min
UNION ALL SELECT 'tickets (current)', count(*)::text FROM realtime.support_tickets_current WHERE NOT _is_deleted
UNION ALL SELECT 'sla breaches', count(*)::text FROM realtime.sla_breaches
UNION ALL SELECT 'micro-batches logged', count(*)::text FROM ops.batch_log
UNION ALL SELECT 'dq checks passed (last run)', (SELECT count(*) FILTER (WHERE passed) || '/' || count(*)
    FROM ops.dq_results WHERE run_id = (SELECT run_id FROM ops.dq_results ORDER BY checked_at DESC LIMIT 1))
"""


def main() -> None:
    with psycopg.connect(Config().warehouse_url) as con:
        for metric, value in con.execute(SQL).fetchall():
            print(f"{metric:32s} {value}")


if __name__ == "__main__":
    main()
