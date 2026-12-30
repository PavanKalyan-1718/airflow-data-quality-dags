"""A backfill-safe Airflow DAG that gates orders data on explicit contracts."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from quality_rules import QualityCheck, validate_checks, partition_checks

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_retry": False,
}


@dag(
    dag_id="daily_orders_quality",
    description="Validate daily orders before downstream reporting consumes them.",
    start_date=datetime(2025, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["data-quality", "orders", "platform"],
)
def daily_orders_quality():
    @task
    def validate_partition(data_interval_start: datetime, data_interval_end: datetime) -> str:
        """Run parameterized checks against the DAG's logical date, not wall time."""
        partition_date = data_interval_start.date()
        hook = PostgresHook(postgres_conn_id="analytics_postgres")

        duplicate_orders = hook.get_first(
            """
            SELECT COUNT(*) - COUNT(DISTINCT order_id)
            FROM analytics.orders
            WHERE order_date = %(partition_date)s
            """,
            parameters={"partition_date": partition_date},
        )[0]
        missing_customer_ids = hook.get_first(
            """
            SELECT COUNT(*)
            FROM analytics.orders
            WHERE order_date = %(partition_date)s AND customer_id IS NULL
            """,
            parameters={"partition_date": partition_date},
        )[0]
        row_count, newest = hook.get_first(
            """
            SELECT COUNT(*), MAX(ingested_at)
            FROM analytics.orders
            WHERE order_date = %(partition_date)s
            """,
            parameters={"partition_date": partition_date},
        )

        validate_checks(
            [
                QualityCheck("duplicate_order_ids", duplicate_orders, 0),
                QualityCheck("missing_customer_ids", missing_customer_ids, 0),
            ] + partition_checks(row_count, newest, data_interval_end - timedelta(hours=6))
        )
        return partition_date.isoformat()

    @task
    def publish_partition(partition_date: str) -> None:
        """Publish an idempotent readiness marker only after all contracts pass."""
        hook = PostgresHook(postgres_conn_id="analytics_postgres")
        hook.run('CREATE TABLE IF NOT EXISTS analytics.published_partitions (partition_date DATE PRIMARY KEY)')
        hook.run('INSERT INTO analytics.published_partitions VALUES (%(d)s) ON CONFLICT DO NOTHING', parameters={'d': partition_date})

    publish_partition(validate_partition())


daily_orders_quality()

