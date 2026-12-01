"""Lakehouse table access with idempotent write primitives.

iceberg (default): ACID tables with MERGE INTO, snapshots/time travel, hidden partitioning.
parquet: a plain-file fallback with the same semantics, used for local tests where the Iceberg
jars are not available. It is slower (read-merge-overwrite) but behaves identically.
"""

from __future__ import annotations

import uuid
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.config import Config

# hidden partitioning per table (Iceberg transforms)
PARTITIONS = {
    ("bronze", "product_events_raw"): ("days", "ingest_ts"),
    ("bronze", "cdc_raw"): ("days", "ingest_ts"),
    ("silver", "product_events"): ("days", "event_ts"),
    ("silver", "product_events_dlq"): ("days", "ingest_ts"),
    ("silver", "cdc_dlq"): ("days", "ingest_ts"),
    ("gold", "account_usage_5min"): ("days", "window_start"),
}


class Lakehouse:
    def __init__(self, spark: SparkSession, cfg: Config | None = None):
        self.spark, self.cfg = spark, cfg or Config()
        self.iceberg = self.cfg.table_format == "iceberg"
        if self.iceberg:
            for ns in ("bronze", "silver", "gold"):
                spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {self.cfg.catalog}.{ns}")

    # ------------------------------------------------------------- naming / reading
    def name(self, layer: str, table: str) -> str:
        if self.iceberg:
            return f"{self.cfg.catalog}.{layer}.{table}"
        return str(Path(self.cfg.lakehouse_path) / layer / table)

    def exists(self, layer: str, table: str) -> bool:
        if self.iceberg:
            return self.spark.catalog.tableExists(self.name(layer, table))
        return (Path(self.name(layer, table)) / "_SUCCESS").exists() or any(
            Path(self.name(layer, table)).glob("*.parquet")
        )

    def read(self, layer: str, table: str) -> DataFrame:
        if self.iceberg:
            return self.spark.table(self.name(layer, table))
        return self.spark.read.parquet(self.name(layer, table))

    def _create(self, df: DataFrame, layer: str, table: str) -> None:
        if self.iceberg:
            w = (
                df.limit(0)
                .writeTo(self.name(layer, table))
                .using("iceberg")
                .tableProperty("format-version", "2")
                .tableProperty("write.merge.mode", "merge-on-read")
            )
            part = PARTITIONS.get((layer, table))
            if part:
                w = w.partitionedBy(getattr(F, part[0])(F.col(part[1])))
            w.createOrReplace()
        else:
            df.limit(0).write.mode("overwrite").parquet(self.name(layer, table))

    def _ensure(self, df: DataFrame, layer: str, table: str) -> None:
        if not self.exists(layer, table):
            self._create(df, layer, table)

    def _view(self, df: DataFrame) -> str:
        v = f"src_{uuid.uuid4().hex[:10]}"
        df.createOrReplaceTempView(v)
        return v

    @staticmethod
    def _on(keys: list[str]) -> str:
        return " AND ".join(f"t.{k} <=> s.{k}" for k in keys)

    # ------------------------------------------------------------- write primitives
    def insert_new(self, df: DataFrame, layer: str, table: str, keys: list[str]) -> None:
        """Insert rows whose key is not present yet. Re-running the same batch is a no-op (idempotent)."""
        self._ensure(df, layer, table)
        if self.iceberg:
            v = self._view(df)
            df.sparkSession.sql(
                f"MERGE INTO {self.name(layer, table)} t USING {v} s ON {self._on(keys)} WHEN NOT MATCHED THEN INSERT *"
            )
        else:
            existing = self.read(layer, table).select(*keys)
            df.join(existing, keys, "left_anti").write.mode("append").parquet(self.name(layer, table))

    def upsert(self, df: DataFrame, layer: str, table: str, keys: list[str], version_col: str | None = None) -> None:
        """Insert or update by key. With version_col, an older change never overwrites a newer one,
        which makes out-of-order or replayed CDC safe."""
        self._ensure(df, layer, table)
        if self.iceberg:
            v = self._view(df)
            cond = f" AND s.{version_col} >= t.{version_col}" if version_col else ""
            df.sparkSession.sql(
                f"MERGE INTO {self.name(layer, table)} t USING {v} s ON {self._on(keys)} "
                f"WHEN MATCHED{cond} THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
            )
        else:
            existing = self.read(layer, table)
            if version_col:
                newer = (
                    df.alias("s")
                    .join(existing.alias("t"), keys, "left")
                    .where(
                        F.col(f"t.{version_col}").isNull() | (F.col(f"s.{version_col}") >= F.col(f"t.{version_col}"))
                    )
                    .select("s.*")
                )
            else:
                newer = df
            kept = existing.join(newer.select(*keys), keys, "left_anti")
            merged = kept.unionByName(newer.select(*existing.columns)).localCheckpoint()
            merged.write.mode("overwrite").parquet(self.name(layer, table))

    def replace(self, df: DataFrame, layer: str, table: str) -> None:
        """Atomically replace a (small) table's contents."""
        if self.iceberg:
            self._ensure(df, layer, table)
            df.writeTo(self.name(layer, table)).overwrite(F.lit(True))
        else:
            df.localCheckpoint().write.mode("overwrite").parquet(self.name(layer, table))

    def delete_where(self, layer: str, table: str, condition: str) -> int:
        """Row-level delete (retention, right-to-be-forgotten). Returns the number of rows removed.
        On Iceberg this is a delete file + new snapshot; the data is physically gone only after
        expire_snapshots removes the older snapshots that still reference it."""
        if not self.exists(layer, table):
            return 0
        n = self.read(layer, table).where(condition).count()
        if n == 0:
            return 0
        if self.iceberg:
            self.spark.sql(f"DELETE FROM {self.name(layer, table)} WHERE {condition}")
        else:
            kept = self.read(layer, table).where(f"NOT ({condition}) OR ({condition}) IS NULL").localCheckpoint()
            kept.write.mode("overwrite").parquet(self.name(layer, table))
        return n

    def delete_keys(self, keys_df: DataFrame, layer: str, table: str, keys: list[str]) -> None:
        """Delete the rows whose key appears in keys_df (e.g. usage windows that became empty)."""
        if not self.exists(layer, table) or not keys_df.take(1):
            return
        if self.iceberg:
            v = self._view(keys_df.select(*keys))
            self.spark.sql(
                f"MERGE INTO {self.name(layer, table)} t USING {v} s ON {self._on(keys)} WHEN MATCHED THEN DELETE"
            )
        else:
            kept = self.read(layer, table).join(keys_df.select(*keys), keys, "left_anti").localCheckpoint()
            kept.write.mode("overwrite").parquet(self.name(layer, table))
