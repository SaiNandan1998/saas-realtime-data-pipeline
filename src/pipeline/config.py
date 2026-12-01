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
    cdc_dlq_topic: str = field(default_factory=lambda: _env("CDC_DLQ_TOPIC", "oltp.dlq"))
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
    # fail the query if Kafka deleted offsets we never read (retention ran out); local resets can set false
    fail_on_data_loss: str = field(default_factory=lambda: _env("FAIL_ON_DATA_LOSS", "true"))

    # governance: keyed hash for user ids (from a secrets manager in production) and retention windows
    pii_hash_key: str = field(default_factory=lambda: _env("PII_HASH_KEY", "dev-only-not-a-secret"))
    bronze_retention_days: int = field(default_factory=lambda: int(_env("BRONZE_RETENTION_DAYS", "30")))
    dlq_retention_days: int = field(default_factory=lambda: int(_env("DLQ_RETENTION_DAYS", "30")))

    # alerting: incidents are written to the warehouse and, if the warehouse is the thing that failed,
    # to this local file; notifications go to SLACK_WEBHOOK_URL and/or ALERT_WEBHOOK_URL
    incident_log_path: str = field(default_factory=lambda: _env("INCIDENT_LOG_PATH", "/tmp/pipeline_incidents.jsonl"))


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
