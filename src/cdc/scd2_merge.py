"""Apply CDC events to a Type 2 customer dimension in Delta Lake."""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import Row
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    BooleanType,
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

CURRENT_END = datetime(9999, 12, 31, 23, 59, 59)

DIM_SCHEMA = StructType(
    [
        StructField("customer_sk", LongType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("city", StringType(), True),
        StructField("tier", StringType(), True),
        StructField("effective_from", TimestampType(), False),
        StructField("effective_to", TimestampType(), False),
        StructField("is_current", BooleanType(), False),
        StructField("source_event_id", LongType(), False),
    ]
)

VALID_TIERS = {"standard", "silver", "gold"}


def _delta_table_exists(path: str) -> bool:
    return (Path(path) / "_delta_log").exists()


def _is_valid_event(event: Row) -> tuple[bool, str | None]:
    if event.operation == "DELETE":
        return True, None
    if not event.email or "@" not in event.email:
        return False, "invalid_email"
    if event.tier not in VALID_TIERS:
        return False, "invalid_tier"
    if not event.first_name or not event.last_name:
        return False, "missing_name"
    return True, None


def _mark_processed(db: dict, event_ids: list[int]) -> None:
    if not event_ids:
        return
    with psycopg2.connect(
        host=db["host"],
        port=db["port"],
        dbname=db["name"],
        user=db["user"],
        password=db["password"],
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                UPDATE customer_cdc_log
                SET processed_at = CURRENT_TIMESTAMP
                WHERE event_id = ANY(%s)
                """,
                (event_ids,),
            )
        conn.commit()


def run() -> None:
    config = load_config()
    db = get_database_config(config)
    staging_path = str(ROOT / config["paths"]["cdc_staging"])
    dim_path = str(ROOT / config["paths"]["dim_customer"])
    quarantine_path = str(ROOT / config["paths"]["quarantine"])

    Path(dim_path).parent.mkdir(parents=True, exist_ok=True)
    Path(quarantine_path).parent.mkdir(parents=True, exist_ok=True)

    spark = build_spark()
    staging_df = spark.read.format("delta").load(staging_path)
    if staging_df.count() == 0:
        print("CDC staging is empty; nothing to merge.")
        spark.stop()
        return

    if _delta_table_exists(dim_path):
        dim_df = spark.read.format("delta").load(dim_path)
    else:
        dim_df = spark.createDataFrame([], DIM_SCHEMA)

    events = staging_df.orderBy("event_id").collect()
    valid_events: list[Row] = []
    quarantine_rows: list[Row] = []
    processed_ids: list[int] = []

    next_sk = (
        dim_df.agg({"customer_sk": "max"}).collect()[0][0] if dim_df.count() else 0
    ) or 0

    for event in events:
        is_valid, reason = _is_valid_event(event)
        if not is_valid:
            quarantine_rows.append(
                Row(
                    event_id=event.event_id,
                    customer_id=event.customer_id,
                    operation=event.operation,
                    quarantine_reason=reason,
                    event_timestamp=event.event_timestamp,
                )
            )
            processed_ids.append(event.event_id)
            continue

        valid_events.append(event)
        processed_ids.append(event.event_id)

        if _delta_table_exists(dim_path) and dim_df.count() > 0:
            dim_table = DeltaTable.forPath(spark, dim_path)
            (
                dim_table.alias("target")
                .merge(
                    spark.createDataFrame([(event.customer_id,)], ["customer_id"]).alias(
                        "source"
                    ),
                    "target.customer_id = source.customer_id AND target.is_current = true",
                )
                .whenMatchedUpdate(
                    set={
                        "effective_to": lit(event.event_timestamp),
                        "is_current": lit(False),
                    }
                )
                .execute()
            )
            dim_df = spark.read.format("delta").load(dim_path)

        if event.operation in ("INSERT", "UPDATE"):
            next_sk += 1
            new_row = Row(
                customer_sk=next_sk,
                customer_id=event.customer_id,
                first_name=event.first_name,
                last_name=event.last_name,
                email=event.email,
                phone=event.phone,
                city=event.city,
                tier=event.tier,
                effective_from=event.event_timestamp,
                effective_to=CURRENT_END,
                is_current=True,
                source_event_id=event.event_id,
            )
            new_df = spark.createDataFrame([new_row], DIM_SCHEMA)
            if not _delta_table_exists(dim_path) or dim_df.count() == 0:
                new_df.write.format("delta").mode("overwrite").save(dim_path)
            else:
                new_df.write.format("delta").mode("append").save(dim_path)
            dim_df = spark.read.format("delta").load(dim_path)

    if quarantine_rows:
        quarantine_df = spark.createDataFrame(quarantine_rows)
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(quarantine_path)
        )

    _mark_processed(db, processed_ids)

    final_dim = spark.read.format("delta").load(dim_path)
    current_count = final_dim.filter(col("is_current") == True).count()  # noqa: E712
    history_count = final_dim.count()
    print(
        f"SCD2 merge complete: {history_count} total versions, "
        f"{current_count} current customers, {len(quarantine_rows)} quarantined"
    )
    spark.stop()


if __name__ == "__main__":
    run()
