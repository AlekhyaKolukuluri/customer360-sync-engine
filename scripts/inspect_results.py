#!/usr/bin/env python3
"""Print Customer360 SCD2 dimension and quarantine summaries."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from common.config_loader import load_config
from common.spark_session import build_spark
from pyspark.sql.functions import col


def run() -> None:
    config = load_config()
    spark = build_spark()

    dim_path = str(ROOT / config["paths"]["dim_customer"])
    dim_df = spark.read.format("delta").load(dim_path)

    print("\n=== Current customers (is_current = true) ===")
    dim_df.filter(col("is_current") == True).select(  # noqa: E712
        "customer_id", "first_name", "last_name", "city", "tier"
    ).orderBy("customer_id").show(truncate=False)

    print("=== Ravi Sharma history (customer_id = 1002) ===")
    dim_df.filter(col("customer_id") == 1002).select(
        "customer_sk",
        "city",
        "tier",
        "effective_from",
        "effective_to",
        "is_current",
    ).orderBy("effective_from").show(truncate=False)

    quarantine_path = ROOT / config["paths"]["quarantine"]
    if (quarantine_path / "_delta_log").exists():
        print("=== Quarantined CDC events ===")
        spark.read.format("delta").load(str(quarantine_path)).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    run()
