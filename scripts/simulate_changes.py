#!/usr/bin/env python3
"""Simulate CRM changes and append rows to the CDC log."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from common.config_loader import load_config
from common.db_config import get_database_config


def _connect(db: dict):
    return psycopg2.connect(
        host=db["host"],
        port=db["port"],
        dbname=db["name"],
        user=db["user"],
        password=db["password"],
    )


def _demo_already_applied(cursor) -> bool:
    cursor.execute(
        "SELECT 1 FROM customer_cdc_log WHERE customer_id = 1006 LIMIT 1"
    )
    return cursor.fetchone() is not None


def run() -> None:
    config = load_config()
    db = get_database_config(config)
    now = datetime.utcnow()

    with _connect(db) as conn:
        with conn.cursor() as cursor:
            if _demo_already_applied(cursor):
                print("Demo CDC events already exist; skipping simulation.")
                return

    changes = [
        {
            "customer_id": 1002,
            "operation": "UPDATE",
            "event_timestamp": now + timedelta(seconds=1),
            "first_name": "Ravi",
            "last_name": "Sharma",
            "email": "ravi.sharma@example.com",
            "phone": "+91-9000000099",
            "city": "Mumbai",
            "tier": "silver",
        },
        {
            "customer_id": 1003,
            "operation": "UPDATE",
            "event_timestamp": now + timedelta(seconds=2),
            "first_name": "Priya",
            "last_name": "Nair",
            "email": "priya.nair@example.com",
            "phone": "+91-9000000003",
            "city": "Chennai",
            "tier": "gold",
        },
        {
            "customer_id": 1004,
            "operation": "DELETE",
            "event_timestamp": now + timedelta(seconds=3),
            "first_name": None,
            "last_name": None,
            "email": None,
            "phone": None,
            "city": None,
            "tier": None,
        },
        {
            "customer_id": 1006,
            "operation": "INSERT",
            "event_timestamp": now + timedelta(seconds=4),
            "first_name": "Karan",
            "last_name": "Mehta",
            "email": "karan.mehta@example.com",
            "phone": "+91-9000000006",
            "city": "Delhi",
            "tier": "standard",
        },
        {
            "customer_id": 1007,
            "operation": "INSERT",
            "event_timestamp": now + timedelta(seconds=5),
            "first_name": "Bad",
            "last_name": "Record",
            "email": "not-an-email",
            "phone": "+91-9000000007",
            "city": "Delhi",
            "tier": "platinum",
        },
    ]

    insert_sql = """
        INSERT INTO customer_cdc_log (
            customer_id, operation, event_timestamp,
            first_name, last_name, email, phone, city, tier
        ) VALUES (
            %(customer_id)s, %(operation)s, %(event_timestamp)s,
            %(first_name)s, %(last_name)s, %(email)s, %(phone)s, %(city)s, %(tier)s
        )
    """

    with _connect(db) as conn:
        with conn.cursor() as cursor:
            for change in changes:
                cursor.execute(insert_sql, change)
        conn.commit()

    print(f"Simulated {len(changes)} CDC events (including 1 invalid record).")


if __name__ == "__main__":
    run()
