"""Load YAML configuration."""

from __future__ import annotations

from pathlib import Path

import yaml


def load_config(config_path: str | None = None) -> dict:
    root = Path(__file__).resolve().parents[2]
    path = Path(config_path) if config_path else root / "config" / "config.yaml"
    with path.open("r", encoding="utf-8") as handle:
        return yaml.safe_load(handle)
