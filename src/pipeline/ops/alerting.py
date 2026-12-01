"""Alerts and incidents.

* `stage(...)` wraps each step of a micro-batch. If a step raises, an incident row records exactly
  which query, batch and stage failed (with the traceback), an alert is sent, and the exception is
  re-raised so Spark stops and restarts from its checkpoint (the batch is retried, idempotently).
* `send_alert(...)` records every alert in ops.alerts and notifies Slack (SLACK_WEBHOOK_URL) and/or a
  generic JSON webhook (ALERT_WEBHOOK_URL, e.g. PagerDuty/Opsgenie or the local alert-receiver).
  The same alert is sent at most once per cooldown window, so one outage doesn't page 500 times.
* The alert path must not depend on the thing that failed: if the warehouse is down, the incident
  goes to a local JSON-lines file and the webhook still fires. Alerting never raises.
"""

from __future__ import annotations

import contextlib
import json
import os
import traceback
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path


def _cooldown_minutes() -> int:
    return int(os.getenv("ALERT_COOLDOWN_MINUTES", "15"))


def _post(url: str, payload: dict, timeout: float = 5.0) -> None:
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(req, timeout=timeout):  # noqa: S310 (URL comes from operator config)
        pass


def send_alert(
    title: str,
    details: str,
    severity: str = "critical",
    source: str = "pipeline",
    wh=None,
    dedup_key: str | None = None,
) -> bool:
    """Record and notify. Returns True if a notification went out (False if suppressed or no channel)."""
    key = dedup_key or title
    alert_id = uuid.uuid4().hex[:16]
    suppressed = False
    if wh is not None:
        try:
            recent = wh.fetch(
                "SELECT 1 FROM ops.alerts WHERE dedup_key = %s AND NOT suppressed "
                "AND created_at > now() - make_interval(mins => %s) LIMIT 1",
                [key, _cooldown_minutes()],
            )
            suppressed = bool(recent)
            wh.execute(
                "INSERT INTO ops.alerts (alert_id, dedup_key, severity, source, title, details, suppressed) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                [alert_id, key, severity, source, title, details[:4000], suppressed],
            )
        except Exception as e:  # warehouse down: still notify
            print(f"[alert] could not record alert in warehouse: {e}")
    print(f"[ALERT][{severity}]{'[suppressed]' if suppressed else ''} {title}: {details[:500]}")
    if suppressed:
        return False

    sent = False
    if url := os.getenv("SLACK_WEBHOOK_URL"):
        try:
            _post(url, {"text": f":rotating_light: *[{severity.upper()}] {title}*\n```{details[:2500]}```"})
            sent = True
        except Exception as e:
            print(f"[alert] slack webhook failed: {e}")
    if url := os.getenv("ALERT_WEBHOOK_URL"):
        try:
            _post(
                url,
                {
                    "alert_id": alert_id,
                    "dedup_key": key,
                    "severity": severity,
                    "source": source,
                    "title": title,
                    "details": details[:4000],
                    "at": datetime.now(UTC).isoformat(),
                },
            )
            sent = True
        except Exception as e:
            print(f"[alert] webhook failed: {e}")
    return sent


def record_incident(wh, query: str, batch_id: int, stage: str, exc: BaseException, fallback_path: str) -> str:
    """Persist which stage failed, then alert. Falls back to a local file if the warehouse is unreachable."""
    incident_id = uuid.uuid4().hex[:16]
    tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-8000:]
    row = {
        "incident_id": incident_id,
        "query": query,
        "batch_id": batch_id,
        "stage": stage,
        "error_class": type(exc).__name__,
        "error_message": str(exc)[:2000],
        "traceback": tb,
        "occurred_at": datetime.now(UTC).isoformat(),
    }
    stored = False
    if wh is not None:
        try:
            wh.upsert("ops.pipeline_incidents", list(row), [list(row.values())], ["incident_id"])
            stored = True
        except Exception as e:
            print(f"[incident] warehouse unavailable ({e}); writing to {fallback_path}")
    if not stored:
        try:
            Path(fallback_path).parent.mkdir(parents=True, exist_ok=True)
            with open(fallback_path, "a") as f:
                f.write(json.dumps(row) + "\n")
        except Exception as e:
            print(f"[incident] could not write fallback log: {e}")
    send_alert(
        f"Pipeline failure in {query} at stage '{stage}'",
        f"batch={batch_id} incident={incident_id}\n{row['error_class']}: {row['error_message']}",
        severity="critical",
        source="streaming",
        wh=wh if stored else None,
        dedup_key=f"incident:{query}:{stage}:{row['error_class']}",
    )
    return incident_id


class StageTracker:
    """`with tracker.stage("silver_merge"): ...` names each step so a failure says exactly where it broke."""

    def __init__(self, wh, query: str, batch_id: int, fallback_path: str):
        self.wh, self.query, self.batch_id, self.fallback_path = wh, query, batch_id, fallback_path
        self.current: str | None = None

    @contextlib.contextmanager
    def stage(self, name: str):
        self.current = name
        try:
            yield
        except Exception as e:
            if not getattr(e, "_incident_recorded", False):
                record_incident(self.wh, self.query, self.batch_id, name, e, self.fallback_path)
                with contextlib.suppress(Exception):
                    e._incident_recorded = True  # outer stages don't record the same failure twice
            raise
