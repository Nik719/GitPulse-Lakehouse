"""SparkSession factory tuned for a single machine processing tens of GB of JSON."""
from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

from .config import settings


def get_spark(app_name: str = "gitpulse", **overrides: str) -> SparkSession:
    # Make sure executors use the same Python as the driver (matters on Windows / venvs).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    conf = {
        "spark.driver.memory": settings.spark_driver_memory,
        "spark.sql.shuffle.partitions": str(settings.shuffle_partitions),
        "spark.sql.session.timeZone": "UTC",
        # Overwrite only the date partitions a run touches, so re-running a day is idempotent.
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.sql.parquet.compression.codec": "zstd",
        "spark.sql.files.maxPartitionBytes": str(256 * 1024 * 1024),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.ui.showConsoleProgress": "false",
        "spark.driver.extraJavaOptions": "-Duser.timezone=UTC",
    }
    conf.update(overrides)

    builder = SparkSession.builder.appName(app_name).master(settings.spark_master)
    for k, v in conf.items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
