#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "==> Stopping containers and removing volumes"
docker compose down -v 2>/dev/null || true

echo "==> Clearing Delta Lake outputs"
rm -rf data/bronze data/gold data/quarantine
mkdir -p data

echo "==> Clearing Spark local artifacts"
rm -rf .spark-warehouse metastore_db derby.log

echo "Environment reset complete. Run ./scripts/run_pipeline.sh to start fresh."
