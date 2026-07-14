#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

run_pipeline_core() {
  echo "==> Bootstrapping initial customer snapshot into CDC log"
  python scripts/bootstrap_snapshot.py

  echo "==> Loading initial SCD2 dimension"
  python src/cdc/extract_cdc.py
  python src/cdc/scd2_merge.py

  echo "==> Simulating CRM CDC events"
  python scripts/simulate_changes.py

  echo "==> Extracting CDC events to Delta staging"
  python src/cdc/extract_cdc.py

  echo "==> Applying SCD Type 2 merges"
  python src/cdc/scd2_merge.py

  echo "==> Quality checks"
  python src/quality/run_checks.py
}

run_local() {
  if [[ ! -d ".venv" ]]; then
    python3 -m venv .venv
  fi

  # shellcheck disable=SC1091
  source .venv/bin/activate
  pip install -q -r requirements.txt

  echo "==> Starting PostgreSQL (Docker)"
  docker compose up -d postgres

  echo "==> Waiting for PostgreSQL to become healthy"
  for _ in $(seq 1 30); do
    if docker compose exec -T postgres pg_isready -U de_user -d customer360 >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done

  run_pipeline_core
}

if [[ "${IN_DOCKER:-}" == "1" ]]; then
  run_pipeline_core
elif command -v java >/dev/null 2>&1 && java -version >/dev/null 2>&1; then
  run_local
else
  echo "Java not found locally — running pipeline via Docker Compose"
  docker compose run --rm pipeline
fi

echo "Customer360 Sync Engine pipeline completed successfully."
