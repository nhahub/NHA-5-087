import os
import time
from datetime import datetime, timedelta

import pymysql
from airflow.sdk import dag, task
from email_alerts import notify_failure, notify_success


# ==========================================
# Settings
# ==========================================

# Inside Docker, Kafka is reached through its internal listener
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

# Remembers the last bar sent for each asset (the logs folder is mounted from your project)
STATE_FILE = "/opt/airflow/logs/producer_state.json"

# How long each run keeps polling Yahoo Finance, and how often
PRODUCER_MINUTES = 5
POLL_SECONDS = 15

# How often the pipeline runs. Examples:
#   "0 */3 * * *"   every 3 hours
#   "0 */6 * * *"   every 6 hours
#   "*/30 * * * *"  every 30 minutes
SCHEDULE = "0 */3 * * *"


def count_fact_rows():
    # Returns None if MySQL settings are not available in the container
    password = os.getenv("MYSQL_PASSWORD")

    if not password:
        return None

    connection = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "host.docker.internal"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=password,
        database=os.getenv("MYSQL_DATABASE", "FinancialDW"),
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM FactMarketTicks")
            return cursor.fetchone()[0]
    finally:
        connection.close()


@dag(
    dag_id="market_streaming_pipeline",
    schedule=SCHEDULE,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": notify_failure,  # email when a task fails after its retry
    },
    on_success_callback=notify_success,  # only sends if ALERT_ON_SUCCESS=true
    tags=["streaming", "kafka"],
)
def market_streaming_pipeline():

    @task
    def rows_before():
        return count_fact_rows()

    @task
    def send_to_kafka():
        from streaming_producer import produce

        return produce(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            duration_minutes=PRODUCER_MINUTES,
            interval_seconds=POLL_SECONDS,
            state_file=STATE_FILE,
        )

    @task
    def verify_load(before, sent):
        # Spark runs as a separate always-on service, so here we only check that it wrote the rows
        if sent == 0:
            print("No new bars were sent (markets may be closed). Nothing to verify.")
            return

        if before is None:
            print(f"Sent {sent} events. MySQL settings not found, skipping verification.")
            return

        for _ in range(9):
            time.sleep(10)
            after = count_fact_rows()

            if after > before:
                print(f"Sent {sent} events, FactMarketTicks grew by {after - before} rows.")
                return

        raise RuntimeError(
            f"Sent {sent} events but no new rows reached FactMarketTicks. "
            "Check that the Spark service is running: "
            "docker compose -f docker-compose.streaming.yaml logs spark"
        )

    before = rows_before()
    sent = send_to_kafka()

    before >> sent
    verify_load(before, sent)


market_streaming_pipeline()