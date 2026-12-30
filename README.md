# Airflow Data Quality DAGs

> An Airflow DAG with tested quality-rule helpers for daily orders partitions. Full runtime integration is not yet verified.

![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8%2B-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![CI](https://img.shields.io/github/actions/workflow/status/PavanKalyan-1718/airflow-data-quality-dags/test.yml?label=tests)

This repository demonstrates how a data platform can keep unreliable partitions out of downstream reporting. The `daily_orders_quality` DAG checks a logical-date partition for duplicate order IDs, missing customer IDs, and stale ingest timestamps before consumers treat the dataset as ready.

## Platform concerns modeled here

- **Backfill-safe scheduling:** checks receive Airflow's `data_interval_start`, never the machine clock.
- **Idempotent reads:** validation queries do not mutate source data and can safely retry.
- **Actionable contracts:** every failed quality rule is reported in one error for faster triage.
- **Operational limits:** the DAG has bounded retries and one active run to avoid competing validations.
- **Connection hygiene:** database access uses an Airflow connection ID rather than embedded credentials.

## Repository layout

```text
dags/daily_orders_quality.py  Airflow DAG and Postgres-backed checks
dags/quality_rules.py         Testable quality contract helpers
tests/                        Fast unit tests independent of Airflow
```

## Run the fast checks

```bash
python -m venv .venv
source .venv/bin/activate
pip install pytest
pytest -q
```

To run the DAG in Airflow, install `requirements.txt`, copy the `dags/` directory into your Airflow DAGs folder, and configure an `analytics_postgres` connection through Airflow's connection management.

## How it can grow

- Add freshness thresholds from a data contract registry.
- Publish quality metrics to Prometheus and alert on repeated failures.
- The downstream publish task now writes an idempotent partition-readiness marker only after checks pass.

## Freshness and missing partitions
The gate rejects empty partitions and compares MAX(ingested_at) with data_interval_end minus six hours. This is an example midnight-UTC deadline for the 06:00 schedule; configure it to your actual load contract. Timestamps must be timezone-aware. catchup=False prevents an initial historical backlog; trigger specific backfills deliberately. Current CI tests pure helpers, not the full Airflow DAG or a real PostgreSQL deployment. Docker/Airflow integration remains required before deployment.
- Add warehouse-specific adapters for BigQuery and Snowflake.

## Why it matters

Reliable orchestration is more than scheduling. A production data platform needs predictable retries, backfills that behave correctly, observable failure states, and quality gates that prevent known-bad data from quietly reaching users.
