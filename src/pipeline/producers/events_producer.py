"""Product-usage event producer (clickstream) for the Kafka topic `app.product_events`.

Real producers are messy, so this one is too, on purpose and deterministically (seeded):
  * duplicates  - the same event re-sent, as at-least-once producers do on retry
  * late events - event_ts far behind the stream, arriving out of order
  * malformed   - bad JSON, missing keys, unparseable timestamps, wrong schema_version
A manifest of exactly what was sent is written so the pipeline's output can be reconciled.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

EVENT_TYPES = [("login", 0.25), ("feature_used", 0.45), ("api_call", 0.25), ("export", 0.05)]
FEATURES = ["dashboards", "alerts", "workflows", "exports", "api", "ai_insights"]
NAMESPACE = uuid.UUID("6f1c2a1e-0000-4000-8000-00000000a11c")


SEED_CSV = Path(__file__).resolve().parents[3] / "oltp" / "seed_accounts.csv"


def account_ids(n: int = 50) -> list[str]:
    """Account ids shared with the OLTP seed and the analytics warehouse."""
    if SEED_CSV.exists():
        with SEED_CSV.open() as f:
            return [r["account_id"] for r in csv.DictReader(f)][:n]
    return [f"ACC-{i:05d}" for i in range(1, n + 1)]


@dataclass
class Manifest:
    sent_messages: int = 0
    unique_valid_events: int = 0
    duplicates: int = 0
    late_events: int = 0
    malformed: int = 0
    first_event_ts: str = ""
    last_event_ts: str = ""


def build_events(
    n: int,
    seed: int,
    base: datetime,
    accounts: list[str],
    dup_rate: float = 0.03,
    late_rate: float = 0.04,
    bad_rate: float = 0.01,
) -> tuple[list[tuple[str, bytes]], Manifest, list[dict]]:
    """Return [(key, value_bytes)] in send order, the manifest, and the unique valid events."""
    rng = random.Random(seed)
    types, weights = zip(*EVENT_TYPES, strict=True)
    messages: list[tuple[str, bytes]] = []
    valid: list[dict] = []
    m = Manifest()
    # events are spread over 30 minutes of event time
    step = timedelta(seconds=1800 / max(n, 1))
    for i in range(n):
        acct = rng.choice(accounts)
        ts = base + i * step
        late = rng.random() < late_rate
        if late:  # arrives now, but happened 12-25 minutes ago (beyond the 10-minute watermark)
            ts -= timedelta(minutes=rng.randint(12, 25))
            m.late_events += 1
        ev_type = rng.choices(types, weights)[0]
        event = {
            "event_id": str(uuid.uuid5(NAMESPACE, f"{seed}-{i}")),
            "schema_version": 1,
            "account_id": acct,
            "user_id": f"{acct}-U{rng.randint(1, 40):03d}",
            "event_type": ev_type,
            "feature": rng.choice(FEATURES) if ev_type != "login" else None,
            "event_ts": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "properties": {"duration_ms": rng.randint(20, 5000), "client": rng.choice(["web", "ios", "api"])},
        }
        if rng.random() < bad_rate:
            kind = rng.choice(["bad_json", "missing_account", "bad_ts", "bad_version"])
            if kind == "bad_json":
                payload = b'{"event_id": "' + event["event_id"].encode() + b'", "account_id": '
            else:
                broken = dict(event)
                if kind == "missing_account":
                    broken.pop("account_id")
                elif kind == "bad_ts":
                    broken["event_ts"] = "yesterday-ish"
                else:
                    broken["schema_version"] = 99
                payload = json.dumps(broken).encode()
            messages.append((acct, payload))
            m.malformed += 1
            continue
        payload = json.dumps(event).encode()
        messages.append((acct, payload))
        valid.append(event)
        if rng.random() < dup_rate:  # producer retry -> exact duplicate message
            messages.append((acct, payload))
            m.duplicates += 1
    m.sent_messages = len(messages)
    m.unique_valid_events = len(valid)
    ts_sorted = sorted(e["event_ts"] for e in valid)
    if ts_sorted:  # a DLQ drill can send only malformed messages
        m.first_event_ts, m.last_event_ts = ts_sorted[0], ts_sorted[-1]
    return messages, m, valid


def produce(bootstrap: str, topic: str, messages: list[tuple[str, bytes]]) -> None:
    from confluent_kafka import Producer

    p = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "zstd",
        }
    )
    errors: list[str] = []

    def on_delivery(err, _msg):
        if err:
            errors.append(str(err))

    for key, value in messages:
        p.produce(topic, key=key.encode(), value=value, on_delivery=on_delivery)
        p.poll(0)
    p.flush(60)
    if errors:
        raise RuntimeError(f"{len(errors)} delivery errors, first: {errors[0]}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--bootstrap", default=None)
    ap.add_argument("--topic", default=None)
    ap.add_argument("--manifest", default="/data/manifests/events_manifest.json", help="'' to skip writing one")
    ap.add_argument("--bad-rate", type=float, default=0.01, help="share of malformed messages (DLQ drills)")
    a = ap.parse_args()

    from pipeline.config import Config

    c = Config()
    base = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=30)
    messages, manifest, _ = build_events(a.events, a.seed, base, account_ids(), bad_rate=a.bad_rate)
    produce(a.bootstrap or c.kafka_bootstrap, a.topic or c.events_topic, messages)
    if a.manifest:
        Path(a.manifest).parent.mkdir(parents=True, exist_ok=True)
        Path(a.manifest).write_text(json.dumps(asdict(manifest), indent=2))
    print(json.dumps(asdict(manifest)))


if __name__ == "__main__":
    main()
