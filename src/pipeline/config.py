"""All configuration comes from environment variables (12-factor); defaults match docker-compose."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Config:
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:19092"))
    events_topic: str = field(default_factory=lambda: _env("EVENTS_TOPIC", "app.product_events"))
    dlq_topic: str = field(default_factory=lambda: _env("DLQ_TOPIC", "app.product_events.dlq"))
    alerts_topic: str = field(default_factory=lambda: _env("ALERTS_TOPIC", "alerts.sla_breach"))
    cdc_prefix: str = field(default_factory=lambda: _env("CDC_TOPIC_PREFIX", "oltp.app"))

    oltp_url: str = field(
        default_factory=lambda: _env("OLTP_URL", "postgresql://postgres:postgres@localhost:5432/saas")
    )
    warehouse_url: str = field(
        default_factory=lambda: _env("WAREHOUSE_URL", "postgresql://postgres:postgres@localhost:5432/warehouse")
    )

    lakehouse_path: str = field(default_factory=lambda: _env("LAKEHOUSE_PATH", "/data/lakehouse"))
    checkpoint_path: str = field(default_factory=lambda: _env("CHECKPOINT_PATH", "/data/checkpoints"))
    table_format: str = field(default_factory=lambda: _env("TABLE_FORMAT", "iceberg"))  # iceberg | parquet
    catalog: str = field(default_factory=lambda: _env("ICEBERG_CATALOG", "lake"))

    watermark: str = field(default_factory=lambda: _env("EVENT_WATERMARK", "10 minutes"))
    window: str = field(default_factory=lambda: _env("USAGE_WINDOW", "5 minutes"))
    trigger: str = field(default_factory=lambda: _env("TRIGGER_INTERVAL", "10 seconds"))
    starting_offsets: str = field(default_factory=lambda: _env("STARTING_OFFSETS", "earliest"))


# First-response SLA targets in minutes (same SLA policy as the analytics project).
SLA_TARGET_MINUTES = {
    ("Enterprise", "P1"): 15,
    ("Enterprise", "P2"): 60,
    ("Enterprise", "P3"): 240,
    ("Enterprise", "P4"): 480,
    ("Growth", "P1"): 30,
    ("Growth", "P2"): 120,
    ("Growth", "P3"): 480,
    ("Growth", "P4"): 1440,
    ("Starter", "P1"): 60,
    ("Starter", "P2"): 240,
    ("Starter", "P3"): 1440,
    ("Starter", "P4"): 2880,
}
