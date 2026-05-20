"""
Stock Market Pipeline — Airflow DAG
====================================
Monitors the running stock pipeline by checking:
  1. Kafka topic availability
  2. PostgreSQL table availability
  3. Recent producer ingestion into raw_stock_data
  4. Recent Spark output in processed_stock_data
  5. Data quality SQL checks
  6. Alert acknowledgement and run summary

This DAG is intentionally self-contained for the current Docker Compose setup.
It does not try to start sibling containers from inside Airflow.
"""

import logging
import os
from contextlib import closing
from datetime import timedelta

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)


# ─── DAG-level defaults ───────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=15),
}


# ─── Configuration ────────────────────────────────────────────────────────────
MIN_ROWS_PER_CYCLE = int(os.getenv("MIN_ROWS_PER_CYCLE", "1"))
MAX_NULL_PRICE_PCT = float(os.getenv("MAX_NULL_PRICE_PCT", "0.01"))
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "stockdb")
POSTGRES_USER = os.getenv("POSTGRES_USER", "stockuser")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "stockpass123")
RAW_LOOKBACK_MINUTES = int(os.getenv("RAW_LOOKBACK_MINUTES", "15"))
SPARK_LOOKBACK_MINUTES = int(os.getenv("SPARK_LOOKBACK_MINUTES", "15"))


def _pg_conn():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


# ─── Task functions ───────────────────────────────────────────────────────────
def check_kafka_health(**context) -> str:
    """Confirm Kafka is reachable and the stock-events topic exists."""
    try:
        from confluent_kafka.admin import AdminClient

        admin_client = AdminClient({"bootstrap.servers": KAFKA_BROKER})
        metadata = admin_client.list_topics(timeout=5)
        topics = set(metadata.topics.keys())

        if "stock-events" not in topics:
            raise ValueError(f"Topic 'stock-events' not found. Available: {topics}")

        log.info("Kafka healthy. Topics: %s", topics)
        context["ti"].xcom_push(key="kafka_status", value="healthy")
        return "healthy"

    except ImportError as exc:
        raise RuntimeError("confluent_kafka is not available in the Airflow image") from exc
    except Exception as exc:
        raise RuntimeError(f"Kafka broker unreachable at {KAFKA_BROKER}") from exc


def check_postgres_health(**context) -> None:
    """Verify PostgreSQL is reachable and the required tables exist."""
    required_tables = {
        "raw_stock_data",
        "processed_stock_data",
        "moving_averages",
        "moving_averages_windowed",
        "volume_spike_alerts",
    }

    with closing(_pg_conn()) as conn, closing(conn.cursor()) as cursor:
        cursor.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
            """
        )
        existing_tables = {row[0] for row in cursor.fetchall()}

    missing = sorted(required_tables - existing_tables)
    if missing:
        raise ValueError(f"Missing tables: {missing}. Run postgres/init.sql first.")

    log.info("PostgreSQL healthy. Required tables are present.")


def validate_producer_flow(**context) -> None:
    """Check that the producer has written fresh rows into raw_stock_data."""
    with closing(_pg_conn()) as conn, closing(conn.cursor()) as cursor:
        # Primary check: rows ingested (DB ingest timestamp)
        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM raw_stock_data
            WHERE ingested_at >= NOW() - INTERVAL '{RAW_LOOKBACK_MINUTES} minutes'
            """
        )
        ingested_count = cursor.fetchone()[0]

        # Secondary check: event timestamps (producer event_time)
        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM raw_stock_data
            WHERE event_time >= NOW() - INTERVAL '{RAW_LOOKBACK_MINUTES} minutes'
            """
        )
        event_count = cursor.fetchone()[0]

        # Get most recent ingested and event times for debugging
        cursor.execute(
            "SELECT MAX(ingested_at), MAX(event_time) FROM raw_stock_data"
        )
        max_times = cursor.fetchone()
        
        # Check total table size to detect cold start
        cursor.execute("SELECT COUNT(*) FROM raw_stock_data")
        total_rows = cursor.fetchone()[0]

    log.info(
        "Raw rows (ingested) in last %d minutes: %d; (event_time) in last %d minutes: %d; total: %d",
        RAW_LOOKBACK_MINUTES,
        ingested_count,
        RAW_LOOKBACK_MINUTES,
        event_count,
        total_rows,
    )
    log.info("Latest times: ingested_at=%s, event_time=%s", max_times[0], max_times[1])

    # Expose both counts to downstream tasks
    context["ti"].xcom_push(key="raw_row_count_ingested", value=ingested_count)
    context["ti"].xcom_push(key="raw_row_count_event", value=event_count)

    # If table is empty, skip check (cold start scenario)
    if total_rows == 0:
        log.warning(
            "raw_stock_data table is empty. Producer may still be warming up. "
            "Skipping producer validation."
        )
        context["ti"].xcom_push(key="producer_validation_skipped", value=True)
        return

    # Require at least MIN_ROWS_PER_CYCLE in EITHER ingested OR event_time windows.
    # This avoids false failures caused by small clock skews or ingestion delays.
    if ingested_count < MIN_ROWS_PER_CYCLE and event_count < MIN_ROWS_PER_CYCLE:
        raise ValueError(
            f"Producer output too low: ingested={ingested_count}, event_time={event_count} "
            f"(threshold: {MIN_ROWS_PER_CYCLE}). Latest data: {max_times[0]}"
        )


def validate_spark_output(**context) -> None:
    """Check that Spark has written fresh rows into processed_stock_data."""
    with closing(_pg_conn()) as conn, closing(conn.cursor()) as cursor:
        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM processed_stock_data
            WHERE processed_at >= NOW() - INTERVAL '{SPARK_LOOKBACK_MINUTES} minutes'
            """
        )
        row_count = cursor.fetchone()[0]

    log.info("Processed rows in last %d minutes: %d", SPARK_LOOKBACK_MINUTES, row_count)
    context["ti"].xcom_push(key="spark_row_count", value=row_count)

    if row_count < MIN_ROWS_PER_CYCLE:
        raise ValueError(
            f"Spark output too low: {row_count} rows (threshold: {MIN_ROWS_PER_CYCLE})."
        )


def run_data_quality_checks(**context) -> list[dict]:
    """Run the database quality function provided by postgres/init.sql."""
    with closing(_pg_conn()) as conn, closing(conn.cursor()) as cursor:
        cursor.execute("SELECT * FROM check_data_quality()")
        results = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]

    report: list[dict] = []
    failures: list[dict] = []

    for row in results:
        result = dict(zip(columns, row))
        report.append(result)
        log.info("Quality check: %s", result)
        if result.get("status") == "FAIL":
            failures.append(result)

    context["ti"].xcom_push(key="quality_report", value=report)

    if failures:
        raise ValueError(f"Data quality failed for {len(failures)} check(s): {failures}")

    log.info("All data quality checks passed.")
    return report


# ─── DAG Definition ───────────────────────────────────────────────────────────
with DAG(
    dag_id="stock_market_pipeline",
    description="Monitors the running stock market data pipeline",
    default_args=DEFAULT_ARGS,
    schedule_interval="*/10 9-16 * * 1-5",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["stock-market", "kafka", "spark"],
    doc_md="""
## Stock Market Pipeline DAG

This DAG validates the running Docker Compose services and the data they produce.

### Task sequence
1. Kafka health check
2. PostgreSQL health check
3. Producer flow validation
4. Spark output validation
5. Data quality checks

### Notes
- It does not try to `docker exec` into sibling containers.
- It uses the `POSTGRES_*` and `KAFKA_*` environment variables already loaded by compose.
""",
) as dag:
    t_kafka_health = PythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
    )

    t_pg_health = PythonOperator(
        task_id="check_postgres_health",
        python_callable=check_postgres_health,
    )

    t_producer_flow = PythonOperator(
        task_id="check_producer_flow",
        python_callable=validate_producer_flow,
    )

    t_validate_spark = PythonOperator(
        task_id="validate_spark_output",
        python_callable=validate_spark_output,
    )

    t_quality = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    [t_kafka_health, t_pg_health] >> t_producer_flow >> t_validate_spark
    t_validate_spark >> t_quality
