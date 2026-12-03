"""
historical_pipeline - Historical data pipeline (MySQL)

Order of tasks:
  prepare_database -> extract -> transform -> reset_tables
  -> load_staging -> load_fact -> extend_dim_date -> verify

Run it by hand from the Airflow UI (Trigger). Two options:
  refresh_from_yahoo      False = use the all_assets.csv that is already there (default)
                          True  = download the last 20 years again
  reset_historical_tables False = stop if staging/fact already have data
                          True  = empty StgHistoricalMarketData and FactHistorical first
                                  (needed when you run the pipeline a second time)
"""

import os
import re
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, get_current_context, task


# Folder of the SQL scripts, as the Airflow container sees it
SQL_DIR = Path("/opt/airflow/sql")

CREATE_SCHEMA_SQL = "01_Create_FinancialDW_Final.sql"
LOAD_FACT_SQL = "02_Load_Historical_Fact.sql"
EXTEND_DIMDATE_SQL = "03_Extend_DimDate.sql"


# Helper functions

def get_connection():
    """Open a connection to MySQL using the settings from the .env file."""
    import pymysql

    password = os.environ.get("MYSQL_PASSWORD")

    if not password:
        raise RuntimeError(
            "MYSQL_PASSWORD is not set. Add it to the .env file "
            "and recreate the containers (docker compose up -d)."
        )

    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "mysql"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_USER", "finance_user"),
        password=password,
        database=os.environ.get("MYSQL_DB", "FinancialDW"),
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=30,
    )


def run_sql(statement):
    """Run ONE SQL statement and return its rows (empty if it returns none)."""
    connection = get_connection()
    try:
        cursor = connection.cursor()
        cursor.execute(statement)
        return cursor.fetchall()
    finally:
        connection.close()


def get_count(table):
    """Return how many rows a table has."""
    rows = run_sql(f"SELECT COUNT(*) FROM {table}")
    return rows[0][0]


def run_sql_file(file_name):
    """Run all the statements inside a .sql file, one by one."""
    path = SQL_DIR / file_name

    if not path.exists():
        raise FileNotFoundError(f"SQL file not found: {path}")

    text = path.read_text(encoding="utf-8-sig")

    # Remove the lines that are only a comment (start with --)
    good_lines = []
    for line in text.splitlines():
        if not line.strip().startswith("--"):
            good_lines.append(line)
    text = "\n".join(good_lines)

    # Remove block comments  /* ... */
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)

    # MySQL runs one statement at a time, so split on ";"
    statements = []
    for piece in text.split(";"):
        if piece.strip() != "":
            statements.append(piece.strip())

    print(f"{file_name}: {len(statements)} statements")

    # One connection for the whole file (statements may depend on each other)
    connection = get_connection()
    try:
        cursor = connection.cursor()
        number = 1
        for statement in statements:
            cursor.execute(statement)
            if cursor.description:
                print(f"  statement {number}:", cursor.fetchall())
            else:
                print(f"  statement {number}: OK, rows affected = {cursor.rowcount}")
            number = number + 1
    finally:
        connection.close()

# DAG

with DAG(
    dag_id="historical_pipeline",
    description="Yahoo Finance (20 years) -> CSV -> MySQL staging -> FactHistorical",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["historical", "mysql"],
    params={
        "refresh_from_yahoo": Param(
            False,
            type="boolean",
            description="true = download the last 20 years from Yahoo Finance again",
        ),
        "reset_historical_tables": Param(
            False,
            type="boolean",
            description="true = empty staging and FactHistorical before loading (re-run)",
        ),
    },
) as dag:

    # Task 1: create any missing table (safe to run many times)
    @task
    def prepare_database():
        run_sql_file(CREATE_SCHEMA_SQL)

    # Task 2: get the CSV file (download it, or check that it exists)
    extract = BashOperator(
        task_id="extract",
        retries=2,
        bash_command="""
set -e
cd /opt/airflow/historical
{% if params.refresh_from_yahoo %}
python extraction.py
{% else %}
if [ ! -f all_assets.csv ]; then
  echo "all_assets.csv was not found in the historical folder."
  echo "Copy it there, or trigger the DAG with refresh_from_yahoo = true."
  exit 1
fi
echo "Using the existing all_assets.csv"
{% endif %}
""",
    )

    # Task 3: clean the data
    transform = BashOperator(
        task_id="transform",
        bash_command="cd /opt/airflow/historical && python transformation.py",
    )

    # Task 4: empty the tables, only if the user asked for it
    @task
    def reset_tables():
        params = get_current_context()["params"]

        if not params.get("reset_historical_tables"):
            print("reset_historical_tables = false, nothing to clean.")
            return

        # Delete the fact first, because it points to the dimensions.
        # The dimensions stay, because the streaming table uses them too.
        run_sql("DELETE FROM FactHistorical")
        run_sql("DELETE FROM StgHistoricalMarketData")

        print("FactHistorical and StgHistoricalMarketData are now empty.")

    # Task 5: load the CSV into the staging table
    load_staging = BashOperator(
        task_id="load_staging",
        bash_command="cd /opt/airflow/historical && python loading.py",
        env={
            "EXPECTED_RECORDS": "{{ 'auto' if params.refresh_from_yahoo else '59506' }}"
        },
        append_env=True,
    )

    # Task 6: move the data from staging to FactHistorical
    @task
    def load_fact():
        if get_count("StgHistoricalMarketData") == 0:
            raise RuntimeError("Staging table is empty.")

        if get_count("FactHistorical") > 0:
            raise RuntimeError(
                "FactHistorical already contains data. Trigger the DAG "
                "with reset_historical_tables = true to reload it."
            )

        run_sql_file(LOAD_FACT_SQL)

    # Task 7: add more dates to DimDate
    @task
    def extend_dim_date():
        if get_count("DimDate") == 0:
            raise RuntimeError("DimDate is empty. Load the historical data first.")

        run_sql_file(EXTEND_DIMDATE_SQL)

    # Task 8: check that staging and fact have the same number of rows
    @task
    def verify():
        staging = get_count("StgHistoricalMarketData")
        fact = get_count("FactHistorical")

        print(f"Staging rows: {staging}")
        print(f"FactHistorical rows: {fact}")

        if staging == 0 or fact == 0:
            raise RuntimeError("Staging or FactHistorical is empty.")

        if staging != fact:
            raise RuntimeError(f"Row counts differ: staging={staging}, fact={fact}.")

        print("Verification passed.")

    # Order of the tasks
    
    prepare_task = prepare_database()
    reset_task = reset_tables()
    load_fact_task = load_fact()
    extend_task = extend_dim_date()
    verify_task = verify()

    prepare_task >> extract >> transform >> reset_task >> load_staging
    load_staging >> load_fact_task >> extend_task >> verify_task