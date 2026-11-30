"""Batch side of the platform. The streaming job runs continuously; Airflow owns the periodic work
around it: Iceberg maintenance, data-quality/reconciliation checks and on-demand replay/backfill."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from airflow import DAG

DEFAULTS = {"owner": "data-platform", "retries": 2, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="lakehouse_maintenance",
    description="Compact small streaming files, expire snapshots, rewrite manifests (Iceberg)",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULTS,
    tags=["iceberg", "maintenance"],
) as maintenance:
    BashOperator(task_id="iceberg_maintenance", bash_command="python -m pipeline.batch.maintenance")

with DAG(
    dag_id="data_quality",
    description="Uniqueness, totals across layers, CDC source-to-warehouse reconciliation, SLA recompute",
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
        bash_command="python -m pipeline.batch.replay --what {{ params.what }}"
        "{% if params.since %} --since {{ params.since }}{% endif %}",
    )
    check = BashOperator(task_id="dq_after_replay", bash_command="python -m pipeline.batch.dq_checks")
    run >> check
