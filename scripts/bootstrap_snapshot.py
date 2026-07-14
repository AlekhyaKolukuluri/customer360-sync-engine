#!/usr/bin/env python3
"""Bootstrap CDC log with initial INSERT snapshots from the customers table."""

from __future__ import annotations

import sys
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from common.config_loader import load_config
from common.db_config import get_database_config


def run() -> None:
    config = load_config()
    db = get_database_config(config)

    sql = """
        INSERT INTO customer_cdc_log (
            customer_id, operation, event_timestamp,
            first_name, last_name, email, phone, city, tier
        )
        SELECT
            customer_id,
            'INSERT',
            updated_at,
            first_name,
            last_name,
            email,
            phone,
            city,
            tier
        FROM customers
        WHERE customer_id NOT IN (
            SELECT customer_id FROM customer_cdc_log WHERE operation = 'INSERT'
        )
    """

    with psycopg2.connect(
        host=db["host"],
        port=db["port"],
        dbname=db["name"],
        user=db["user"],
        password=db["password"],
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql)
            inserted = cursor.rowcount
        conn.commit()

    print(f"Bootstrapped {inserted} INSERT CDC events from customers snapshot.")


if __name__ == "__main__":
    run()
