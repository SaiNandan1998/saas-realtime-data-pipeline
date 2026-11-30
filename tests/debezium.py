"""Helpers that build Debezium-shaped change events (JSON converter, schemas disabled)."""

from __future__ import annotations

import json


def envelope(op: str, before: dict | None, after: dict | None, lsn: int, ts_ms: int = 1_764_460_800_000) -> str:
    return json.dumps(
        {
            "before": before,
            "after": after,
            "op": op,
            "ts_ms": ts_ms,
            "source": {"lsn": lsn, "ts_ms": ts_ms, "db": "saas", "schema": "app"},
        }
    )


def kafka_record(topic: str, key: str, value: str | None, partition: int, offset: int, ts: str) -> dict:
    return {"key": key, "value": value, "topic": topic, "partition": partition, "offset": offset, "timestamp": ts}
