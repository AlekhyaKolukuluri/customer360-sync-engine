"""Shared Spark session factory with Delta Lake support."""

from __future__ import annotations

from pyspark.sql import SparkSession


def build_spark(app_name: str = "Customer360SyncEngine") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.0,org.postgresql:postgresql:42.7.3",
        )
        .getOrCreate()
    )
