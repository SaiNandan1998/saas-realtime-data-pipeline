"""Streams every micro-batch's progress (rows, rates, duration, watermark) into ops.stream_progress,
so lag and throughput can be charted in Grafana and alerted on."""

from __future__ import annotations

import json

from pyspark.sql.streaming import StreamingQueryListener

from pipeline.ops.alerting import send_alert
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
        if event.exception:  # a clean stop (deploy, availableNow run finishing) is not an incident
            send_alert(
                "Streaming query terminated with an error",
                f"query id={event.id} run={event.runId}\n{str(event.exception)[:3000]}\n"
                "The container restarts and resumes from the checkpoint; see ops.pipeline_incidents for the stage.",
                severity="critical",
                source="streaming",
                wh=self.wh,
                dedup_key=f"terminated:{event.id}",
            )
