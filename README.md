# Customer360 Sync Engine

> **CDC pipeline with SCD Type 2 for customer dimension history**  
> Simulated CRM changes merged into Delta Lake with quarantine and validation.

[![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)]()
[![PySpark](https://img.shields.io/badge/PySpark-3.5-orange.svg)]()
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-green.svg)]()
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue.svg)]()

## Overview

Customer360 Sync Engine replicates enterprise CRM integration patterns: a PostgreSQL source emits **change-data-capture (CDC)** events, PySpark extracts unprocessed changes, and a **Slowly Changing Dimension Type 2 (SCD2)** merge maintains full customer attribute history in Delta Lake.

Invalid records (bad email, unsupported tier) are quarantined instead of breaking the pipeline.

## Architecture

```mermaid
flowchart LR
    A[PostgreSQL customers] --> B[customer_cdc_log]
    B --> C[CDC Staging Delta]
    C --> D{Validation}
    D -->|Valid| E[SCD2 Merge]
    D -->|Invalid| Q[Quarantine Delta]
    E --> F[dim_customer_scd2]
    E --> G[Mark events processed]
```

| Component | Description |
|-----------|-------------|
| **Source** | PostgreSQL `customers` table (simulated CRM) |
| **CDC Log** | Append-only `customer_cdc_log` with INSERT / UPDATE / DELETE |
| **Staging** | Unprocessed events extracted to Delta bronze |
| **Gold** | `dim_customer_scd2` with `effective_from`, `effective_to`, `is_current` |
| **Quarantine** | Invalid CDC events isolated with reason codes |

## Tech Stack

- **CDC** — operation-level change log (Debezium-compatible pattern)
- **PySpark + Delta Lake** — SCD2 merges with ACID guarantees
- **PostgreSQL** — source system simulation via Docker
- **Python** — event simulation and processing markers

## Quick Start

**Prerequisites:** Python 3.10+, Java 11+, Docker

```bash
cd customer360-sync-engine
chmod +x scripts/run_pipeline.sh
./scripts/run_pipeline.sh
```

Pipeline steps:
1. Start PostgreSQL via Docker Compose
2. Bootstrap initial customer snapshot into CDC log
3. Build initial SCD2 dimension
4. Simulate CRM updates, deletes, and new sign-ups
5. Extract → merge → validate

### Reset and re-run

```bash
./scripts/reset_environment.sh
./scripts/run_pipeline.sh
```

### Inspect output

```bash
source .venv/bin/activate   # or use Docker: docker compose run --rm pipeline python scripts/inspect_results.py
python scripts/inspect_results.py
```

## Simulated CRM Changes

The demo run applies realistic changes:

| Customer | Operation | Change |
|----------|-----------|--------|
| 1002 Ravi | UPDATE | City → Mumbai, tier → silver |
| 1003 Priya | UPDATE | tier → gold |
| 1004 Arjun | DELETE | Customer removed |
| 1006 Karan | INSERT | New customer |
| 1007 Bad | INSERT | Invalid email/tier → **quarantined** |

## Project Structure

```
customer360-sync-engine/
├── config/config.yaml
├── docker-compose.yml          # PostgreSQL 16
├── sql/
│   ├── init_schema.sql
│   └── seed_data.sql
├── scripts/
│   ├── bootstrap_snapshot.py   # Initial CDC snapshot
│   ├── simulate_changes.py     # CRM change simulator
│   ├── inspect_results.py      # View SCD2 + quarantine output
│   ├── reset_environment.sh    # Wipe Postgres volume + Delta outputs
│   └── run_pipeline.sh
└── src/
    ├── cdc/extract_cdc.py      # Postgres → Delta staging
    ├── cdc/scd2_merge.py       # Type 2 dimension merge
    └── quality/run_checks.py
```

## Inspecting Results

```bash
source .venv/bin/activate

# Current vs historical customer versions
python - <<'PY'
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder.master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
dim = spark.read.format("delta").load("data/gold/delta/dim_customer_scd2")
dim.filter(col("customer_id") == 1002).orderBy("effective_from").show(truncate=False)
dim.filter(col("is_current") == True).select("customer_id", "city", "tier").show()
PY
```

## Production Deployment

| Local (demo) | Production |
|--------------|------------|
| PostgreSQL CDC log | Debezium + Kafka or Databricks CDC |
| psycopg2 extract | Spark Structured Streaming / Autoloader |
| Local Delta paths | S3 + Unity Catalog |
| Docker Postgres | RDS / Salesforce Fivetran → staging |

## Resume Bullet (example)

> **Customer360 Sync Engine** — Implemented CDC ingestion from a simulated CRM source into Delta Lake, applying SCD Type 2 merges for customer attribute history, idempotent processing markers, and quarantine logic for invalid records.

## Author

**Alekhya Kolukuluri** — [GitHub](https://github.com/AlekhyaKolukuluri) | [LinkedIn](https://linkedin.com/in/alekhya-k-4752b322a/)
