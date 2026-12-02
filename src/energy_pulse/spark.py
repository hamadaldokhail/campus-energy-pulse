"""Local SparkSession with Delta Lake, tuned for small data on a 2-core Colab VM."""
from __future__ import annotations

import os
import time

from pyspark.sql import SparkSession


def pin_process_to_utc() -> None:
    """PySpark turns collected timestamps into naive datetimes in the *Python process*
    time zone.  Pinning it to UTC keeps every timestamp in the project in UTC."""
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()


def get_spark(app_name: str = "campus-energy-pulse", shuffle_partitions: int = 1) -> SparkSession:
    """Each batch is a few dozen rows, so Spark's fixed costs per job and per Delta
    commit dominate.  Settings below were chosen by timing 5-batch runs on a free
    Colab VM: 19.0 s/batch -> 14.5 s/batch before the Gold change (see README)."""
    from delta import configure_spark_with_delta_pip

    pin_process_to_utc()
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")  # store and compare in UTC
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "3g")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.databricks.delta.writeChecksumFile.enabled", "false")
        .config("spark.databricks.delta.merge.materializeSource", "none")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
