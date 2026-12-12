from __future__ import annotations

import os

from pyspark.sql import SparkSession


def lab_session(driver_memory: str | None = None, cores: str = "*") -> SparkSession:
    """Local Spark with stock defaults (200 shuffle partitions, AQE on); experiments override per variant.

    The UI stays on because metrics are read from its REST API.
    """
    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("spark-performance-lab")
        .config("spark.driver.memory", driver_memory or os.environ.get("SPARKLAB_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.retainedJobs", "5000")
        .config("spark.ui.retainedStages", "10000")
        .config("spark.sql.ui.retainedExecutions", "5000")
        .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
