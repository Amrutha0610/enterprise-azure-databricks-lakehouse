"""Spark session creation for local runs and Databricks."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from lakehouse.config import Settings

SESSION_DEFAULTS = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.adaptive.enabled": "true",
    # Every table records row-level changes; the next layer reads only those.
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed": "true",
}


def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(settings: Settings) -> SparkSession:
    """Return a configured session, reusing the cluster's own session on Databricks."""
    if on_databricks():
        spark = SparkSession.builder.getOrCreate()
        for key, value in {**SESSION_DEFAULTS, **settings.spark}.items():
            spark.conf.set(key, value)
        return spark

    # Imported here because Databricks ships Delta without the pip helper.
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("retail-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )
    for key, value in {**SESSION_DEFAULTS, **settings.spark}.items():
        builder = builder.config(key, value)
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
