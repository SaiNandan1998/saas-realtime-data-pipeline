"""Volume anomaly detection on ingested event counts.

A pipeline can be "green" (no errors) while the data is wrong: an upstream outage sends nothing, a
retry storm or bot sends 10x. This compares the latest 5-minute bucket of events with the trailing
24 hours using a robust z-score (median and MAD, so one past spike doesn't hide the next one).

Used by the data-quality suite (check `event_volume_within_normal_range`) and mirrored by a Grafana
alert rule for "no events for 15 minutes", which also catches a stalled producer or consumer.
"""

from __future__ import annotations

from dataclasses import dataclass
from statistics import median

MIN_HISTORY_BUCKETS = 12  # one hour of 5-minute buckets before judging; new pipelines aren't flagged


@dataclass
class VolumeVerdict:
    anomalous: bool
    current: float
    baseline: float
    score: float
    reason: str


def robust_z(current: float, history: list[float]) -> tuple[float, float]:
    med = median(history)
    mad = median(abs(x - med) for x in history)
    # 1.4826 * MAD estimates the standard deviation for normal data; floor avoids dividing by ~0
    scale = max(1.4826 * mad, 0.1 * med, 1.0)
    return (current - med) / scale, med


def assess_volume(current: float, history: list[float], threshold: float = 4.0) -> VolumeVerdict:
    if len(history) < MIN_HISTORY_BUCKETS:
        return VolumeVerdict(False, current, 0.0, 0.0, f"insufficient history ({len(history)} buckets)")
    z, med = robust_z(current, history)
    if med > 0 and current == 0:
        return VolumeVerdict(True, current, med, z, "drop to zero")
    if abs(z) > threshold:
        return VolumeVerdict(True, current, med, z, "spike" if z > 0 else "drop")
    return VolumeVerdict(False, current, med, z, "normal")


BUCKETS_SQL = """
WITH b AS (
    SELECT date_bin('5 minutes', logged_at, TIMESTAMPTZ '2000-01-01') AS bucket, sum(rows_in) AS rows_in
    FROM ops.batch_log
    WHERE query = 'events' AND logged_at > now() - interval '24 hours'
    GROUP BY 1
)
SELECT rows_in FROM b WHERE bucket < date_bin('5 minutes', now(), TIMESTAMPTZ '2000-01-01') ORDER BY bucket
"""


def check_warehouse_volume(wh) -> VolumeVerdict:
    """Latest complete bucket vs the earlier ones. Empty buckets are absent from batch_log, which is
    fine: a full stop shows up as freshness / no-data alerts instead."""
    counts = [float(r[0]) for r in wh.fetch(BUCKETS_SQL)]
    if not counts:
        return VolumeVerdict(False, 0.0, 0.0, 0.0, "no history")
    return assess_volume(counts[-1], counts[:-1])
