"""Validate Customer360 SCD2 outputs."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from common.config_loader import load_config
from common.spark_session import build_spark
from pyspark.sql.functions import col, count


def _assert_condition(name: str, passed: bool) -> None:
    status = "PASS" if passed else "FAIL"
    print(f"[{status}] {name}")
    if not passed:
        raise AssertionError(name)


def run() -> None:
    config = load_config()
    paths = config["paths"]
    spark = build_spark()

    dim_path = str(ROOT / paths["dim_customer"])
    dim_df = spark.read.format("delta").load(dim_path)

    current_df = dim_df.filter(col("is_current") == True)  # noqa: E712
    _assert_condition("has_current_customers", current_df.count() > 0)

    duplicate_current = (
        current_df.groupBy("customer_id")
        .agg(count("*").alias("cnt"))
        .filter(col("cnt") > 1)
        .count()
    )
    _assert_condition("single_current_row_per_customer", duplicate_current == 0)

    ravi_versions = dim_df.filter(col("customer_id") == 1002).count()
    _assert_condition("updated_customer_has_history", ravi_versions >= 2)

    deleted_current = (
        current_df.filter(col("customer_id") == 1004).count()
    )
    _assert_condition("deleted_customer_not_current", deleted_current == 0)

    new_customer = current_df.filter(col("customer_id") == 1006).count()
    _assert_condition("inserted_customer_is_current", new_customer == 1)

    quarantine_path = ROOT / paths["quarantine"]
    if (quarantine_path / "_delta_log").exists():
        quarantine_count = spark.read.format("delta").load(str(quarantine_path)).count()
        _assert_condition("invalid_event_quarantined", quarantine_count >= 1)

    print("All Customer360 quality checks passed.")
    spark.stop()


if __name__ == "__main__":
    run()
