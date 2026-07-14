"""Extract unprocessed CDC events from PostgreSQL into Delta staging."""

from __future__ import annotations

import sys
from pathlib import Path

import psycopg2
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from common.config_loader import load_config
from common.db_config import get_database_config
from common.spark_session import build_spark

CDC_SCHEMA = StructType(
    [
        StructField("event_id", LongType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("operation", StringType(), False),
        StructField("event_timestamp", TimestampType(), False),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("city", StringType(), True),
        StructField("tier", StringType(), True),
    ]
)

EXTRACT_QUERY = """
    SELECT
        event_id,
        customer_id,
        operation,
        event_timestamp,
        first_name,
        last_name,
        email,
        phone,
        city,
        tier
    FROM customer_cdc_log
    WHERE processed_at IS NULL
    ORDER BY event_id
"""


def run() -> None:
    config = load_config()
    db = get_database_config(config)
    staging_path = str(ROOT / config["paths"]["cdc_staging"])
    Path(staging_path).parent.mkdir(parents=True, exist_ok=True)

    with psycopg2.connect(
        host=db["host"],
        port=db["port"],
        dbname=db["name"],
        user=db["user"],
        password=db["password"],
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(EXTRACT_QUERY)
            rows = cursor.fetchall()

    if not rows:
        print("No unprocessed CDC events found.")
        return

    spark = build_spark()
    cdc_df = spark.createDataFrame(rows, schema=CDC_SCHEMA)
    (
        cdc_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(staging_path)
    )
    print(f"Extracted {cdc_df.count()} CDC events to {staging_path}")
    spark.stop()


if __name__ == "__main__":
    run()
