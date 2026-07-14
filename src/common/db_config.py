"""Database connection settings with optional environment overrides."""

from __future__ import annotations

import os


def get_database_config(config: dict) -> dict:
    db = dict(config["database"])
    db["host"] = os.getenv("DB_HOST", db["host"])
    db["port"] = int(os.getenv("DB_PORT", db["port"]))
    return db
