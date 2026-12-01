"""Batch side of the platform. The streaming job runs continuously as its own service (restarted on
failure, resuming from its checkpoint); Airflow owns the periodic and on-demand work around it:
maintenance + retention, data quality, replay/backfill, DLQ redrive and right-to-be-forgotten requests.

Every task retries twice, then alerts (Slack / webhook) with the DAG, task, try number and log URL.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from airflow import DAG


def alert_on_failure(context) -> None:
    """Runs after the final retry fails. Imported lazily so the DAG file parses without the package."""
    ti = context["task_instance"]
    try:
        from pipeline.config import Config
        from pipeline.ops.alerting import send_alert
        from pipeline.ops.warehouse import Warehouse

        send_alert(
            f"Airflow task failed: {ti.dag_id}.{ti.task_id}",
            f"run={context.get('run_id')} try={ti.try_number}\nerror={context.get('exception')}\nlog={ti.log_url}",
            severity="critical",
            source="airflow",
            wh=Warehouse(Config().warehouse_url),
            dedup_key=f"airflow:{ti.dag_id}.{ti.task_id}",
        )
    except Exception as e:  # never let the callback hide the original failure
        print(f"alert_on_failure could not send: {e}")


DEFAULTS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="lakehouse_maintenance",
    description="Retention (bronze, DLQ), compaction, snapshot expiry, manifest rewrite (Iceberg)",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULTS,
    tags=["iceberg", "maintenance", "governance"],
) as maintenance:
    BashOperator(task_id="retention_and_iceberg_maintenance", bash_command="python -m pipeline.batch.maintenance")

with DAG(
    dag_id="data_quality",
    description="Uniqueness, totals across layers, CDC source-to-warehouse reconciliation, SLA recompute, PII check",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULTS,
    tags=["dq"],
) as dq:
    BashOperator(task_id="run_dq_suite", bash_command="python -m pipeline.batch.dq_checks")

with DAG(
    dag_id="replay_backfill",
    description="Rebuild silver/gold/warehouse from bronze (idempotent). Trigger manually with params.",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULTS,
    params={"what": Param("all", enum=["all", "events", "cdc"]), "since": Param("", type="string")},
    tags=["replay"],
) as replay:
    run = BashOperator(
        task_id="replay",
        env={"REPLAY_SINCE": "{{ params.since }}"},
        append_env=True,
        bash_command='python -m pipeline.batch.replay --what {{ params.what }} ${REPLAY_SINCE:+--since "$REPLAY_SINCE"}',
    )
    check = BashOperator(task_id="dq_after_replay", bash_command="python -m pipeline.batch.dq_checks")
    run >> check

with DAG(
    dag_id="dlq_redrive",
    description="After a parser/schema fix: dry-run, redrive recoverable DLQ records, then re-check quality",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULTS,
    params={"what": Param("all", enum=["all", "events", "cdc"])},
    tags=["dlq"],
) as dlq:
    dry = BashOperator(
        task_id="dry_run", bash_command="python -m pipeline.batch.dlq_redrive --what {{ params.what }} --dry-run"
    )
    go = BashOperator(task_id="redrive", bash_command="python -m pipeline.batch.dlq_redrive --what {{ params.what }}")
    after = BashOperator(task_id="dq_after_redrive", bash_command="python -m pipeline.batch.dq_checks")
    dry >> go >> after

with DAG(
    dag_id="right_to_be_forgotten",
    description="Erase one end user from bronze, silver, DLQ and aggregates; audit in ops.erasure_log",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={**DEFAULTS, "retries": 0},  # erasure is idempotent, but a failure needs a human look
    params={"user_id": Param("", type="string", minLength=1), "request_id": Param("", type="string")},
    tags=["governance", "privacy"],
) as rtbf:
    erase = BashOperator(  # ids travel as env vars, never spliced into the shell command (no injection)
        task_id="erase_user",
        env={"DSR_USER_ID": "{{ params.user_id }}", "DSR_REQUEST_ID": "{{ params.request_id }}"},
        append_env=True,
        bash_command='python -m pipeline.batch.forget_user --user-id "$DSR_USER_ID"'
        ' ${DSR_REQUEST_ID:+--request-id "$DSR_REQUEST_ID"}',
    )
    verify = BashOperator(task_id="dq_after_erasure", bash_command="python -m pipeline.batch.dq_checks")
    erase >> verify
