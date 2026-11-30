"""Streams every micro-batch's progress (rows, rates, duration, watermark) into ops.stream_progress,
so lag and throughput can be charted in Grafana and alerted on."""

from __future__ import annotations

import json

from pyspark.sql.streaming import StreamingQueryListener

from pipeline.ops.warehouse import Warehouse


class ProgressToWarehouse(StreamingQueryListener):
    def __init__(self, warehouse: Warehouse):
        self.wh = warehouse

    def onQueryStarted(self, event):  # noqa: N802 (Spark API names)
        print(f"[stream] started {event.name} id={event.id}")

    def onQueryProgress(self, event):  # noqa: N802
        p = json.loads(event.progress.json)
        try:
            self.wh.upsert(
                "ops.stream_progress",
                [
                    "query",
                    "run_id",
                    "batch_id",
                    "num_input_rows",
                    "input_rows_per_sec",
                    "processed_rows_per_sec",
                    "trigger_ms",
                    "watermark",
                    "event_ts",
                ],
                [
                    [
                        p.get("name"),
                        p.get("runId"),
                        p.get("batchId"),
                        p.get("numInputRows"),
                        p.get("inputRowsPerSecond") or 0.0,
                        p.get("processedRowsPerSecond") or 0.0,
                        (p.get("durationMs") or {}).get("triggerExecution"),
                        (p.get("eventTime") or {}).get("watermark"),
                        p.get("timestamp"),
                    ]
                ],
                ["run_id", "batch_id"],
            )
        except Exception as e:  # metrics must never break the pipeline
            print(f"[stream] progress logging failed: {e}")

    def onQueryIdle(self, event):  # noqa: N802
        pass

    def onQueryTerminated(self, event):  # noqa: N802
        print(f"[stream] terminated id={event.id} exception={event.exception}")
