from __future__ import annotations

from pyspark.sql import SparkSession

from pipeline.config import Config

SPARK_VERSION = "3.5.3"
ICEBERG_VERSION = "1.6.1"
PACKAGES = {
    "kafka": f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    "iceberg": f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
}


def build_session(app: str, cfg: Config | None = None, kafka: bool = True, master: str | None = None) -> SparkSession:
    cfg = cfg or Config()
    b = SparkSession.builder.appName(app)
    if master:
        b = b.master(master)
    pkgs = []
    if kafka:
        pkgs.append(PACKAGES["kafka"])
    if cfg.table_format == "iceberg":
        pkgs.append(PACKAGES["iceberg"])
        b = (
            b.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(f"spark.sql.catalog.{cfg.catalog}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{cfg.catalog}.type", "hadoop")
            .config(f"spark.sql.catalog.{cfg.catalog}.warehouse", cfg.lakehouse_path)
        )
    if pkgs:
        b = b.config("spark.jars.packages", ",".join(pkgs))
    return (
        b.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
