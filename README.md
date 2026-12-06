"# NHA-5-087"


# Investment Decision Data Platform

An end-to-end data engineering project that collects **historical** and **real-time** market prices for 10 assets, stores them in a **MySQL data warehouse**, analyzes them with **SQL views**, and presents the results on a **web dashboard**. Everything is orchestrated by **Apache Airflow** and runs in **Docker**.

> Track: Data Engineering · Team 2 · Instructor: Ahmed Azab

![Architecture](docs/architecture.png)

## Table of Contents

- [What it does](#what-it-does)
- [Tech stack](#tech-stack)
- [Repository structure](#repository-structure)
- [The data](#the-data)
- [Warehouse schema](#warehouse-schema)
- [Pipelines](#pipelines)
- [Monitoring and alerts](#monitoring-and-alerts)
- [Analysis](#analysis)
- [Dashboard](#dashboard)
- [Getting started](#getting-started)
- [Day-to-day operation](#day-to-day-operation)
- [Known limitations](#known-limitations)
- [Roadmap](#roadmap)
- [Disclaimer](#disclaimer)

## What it does

1. **Historical pipeline.** Loads about 26 years of daily prices (2000 to 2026, 59,506 rows) into a staging table and then into a star schema.
2. **Streaming pipeline.** Every 3 hours, an Airflow task polls Yahoo Finance for one-minute prices and publishes them to Kafka. A Spark Structured Streaming job validates them, computes financial metrics and appends them to MySQL.
3. **Analysis.** 18 SQL views answer questions such as which asset gave the best return for its risk, how assets behaved in crises, and which assets move together.
4. **Dashboard.** A bilingual (Arabic and English) web app reads the views and shows them on five pages.
5. **Monitoring.** Airflow sends an email when a task fails, and a verification task checks that streamed rows really reached MySQL.

## Tech stack

| Layer | Tool | Role |
|---|---|---|
| Language | Python | Extraction, transformation, loading, producer |
| Source | `yfinance` (Yahoo Finance) | Daily history and one-minute prices |
| Orchestration | Apache Airflow 3.4 (CeleryExecutor, PostgreSQL 16, Redis 7.2) | Scheduling, retries, task history |
| Messaging | Apache Kafka 4.4 (KRaft, single broker) | Buffer between producer and Spark |
| Processing | Apache Spark 4.3 Structured Streaming | Parsing, quality checks, metrics, loading |
| Warehouse | MySQL 8.0+ | Star schema and analysis views |
| Runtime | Docker Compose on Windows (WSL2) | Reproducible environment |
| Alerts | Gmail SMTP (app password) | Failure emails |
| Dashboard | Web app (port 5000) | Charts and explanations |

## Repository structure

```text
.
├── dags/
│   ├── historical_pipeline.py        # Airflow DAG: batch load (8 tasks, manual trigger)
│   └── market_streaming_dag.py       # Airflow DAG: producer + verification (every 3 hours)
├── plugins/
│   ├── streaming_producer.py         # Yahoo Finance -> Kafka producer
│   └── email_alerts.py               # failure and success emails
├── spark/
│   └── streaming.py                  # Spark Structured Streaming job (Kafka -> MySQL)
├── historical/
│   ├── extraction.py                 # downloads prices, writes all_assets.csv
│   ├── transformation.py             # cleans data, computes metrics
│   ├── loading.py                    # validates and loads the staging table
│   └── all_assets.csv                # extracted history (input of the transformation)
├── sql/
│   ├── 01_Create_FinancialDW_Final.sql
│   ├── 02_Load_Historical_Fact.sql
│   ├── 03_Extend_DimDate.sql
│   ├── 04_Create_FactMarketTicks_MySQL.sql   # fallback if the table is missing
│   ├── 05_Create_Analysis_Views.sql
│   └── 06_Create_Streaming_Views.sql
├── drivers/                          # MySQL Connector/J jar (download, not committed)
├── docs/architecture.png
├── Dockerfile                        # Airflow image + pymysql, yfinance, kafka-python
├── docker-compose.yaml               # Airflow stack
├── docker-compose.streaming.yaml     # Kafka + Spark
├── .env.example                      # copy to .env and fill in
└── README.md
```


<img width="2600" height="1170" alt="project_infographic" src="https://github.com/user-attachments/assets/e12c1cd2-82b6-42b5-90d0-d82209509c84" />

Generated at runtime and not committed: `.env`, `logs/`, `checkpoints/`, `metrics_state/`, `ivy-cache/`, `historical/historical_market_data.csv`.

## The data

**Assets (same 10 in both pipelines):** Amazon, Apple, Meta, Microsoft, Nvidia (stocks), S&P 500 (index), Gold and Brent Crude Oil (commodities), USD/EGP (currency), Bitcoin (cryptocurrency). Assets start on different dates; for example Bitcoin starts in 2014.

**Five metrics, calculated per asset:**

| Metric | Meaning |
|---|---|
| Return | Percentage change from the previous price |
| Peak | Highest price so far |
| Drawdown | Distance below the peak (price / peak - 1) |
| Volatility | Standard deviation of recent returns |
| Rolling return | Change compared with the price 10 rows earlier |

The first rows of each asset have no history, so return, volatility and rolling return are NULL there. This is expected, not an error.

## Warehouse schema

A star schema in the `FinancialDW` database:

- `DimAsset`: one row per asset (key, name, unique symbol, type).
- `DimDate`: one row per calendar day (`DateKey` as YYYYMMDD, year, month, weekday). Extended to the end of next year so streaming lookups never fail.
- `StgHistoricalMarketData`: landing table for the validated CSV.
- `FactHistorical`: daily history, unique per asset and day.
- `FactMarketTicks`: streaming events, with a unique `EventId`, a positive-price check, event time, Kafka time and `LoadedAt`.

## Pipelines

### Historical (`historical_pipeline`, run on demand)

`prepare_database` -> `extract` -> `transform` -> `reset_tables` -> `load_staging` -> `load_fact` -> `extend_dim_date` -> `verify`

- Parameters: `refresh_from_yahoo` (download again) and `reset_historical_tables` (empty staging and fact first).
- `load_staging` validates columns, row count (59,506), NULLs and duplicates, then inserts in batches of 1,000 inside one transaction (commit on success, rollback on error).
- `load_fact` refuses to run if staging is empty or the fact table already has data.
- `verify` checks that staging and fact have the same number of rows.

### Streaming (`market_streaming_pipeline`, every 3 hours)

`rows_before` -> `send_to_kafka` -> `verify_load`

- `send_to_kafka` polls Yahoo Finance every 15 seconds for 5 minutes and sends each new one-minute bar as JSON to the Kafka topic `market-data`. A state file stops the same bar from being sent twice.
- Spark runs as a separate always-on service: it reads the topic in 10-second micro-batches, validates records, computes the metrics, joins `DimAsset` and `DimDate`, and appends to `FactMarketTicks` over JDBC. Checkpointing lets it resume after a stop, and `event_id` is used to skip duplicates.
- `verify_load` waits up to 90 seconds for new rows and fails if none arrive.

## Monitoring and alerts

`plugins/email_alerts.py` is attached to the streaming DAG as a failure callback. The email contains the DAG, task, run id, time, a hint about where to look first and a link to the task log. Set `ALERT_ON_SUCCESS=true` to also receive an email after successful runs. If Airflow itself or the machine is down, no email can be sent.

## Analysis

Run `05_Create_Analysis_Views.sql` and `06_Create_Streaming_Views.sql` once. Views always read the latest rows.

| Question | View |
|---|---|
| Is the data complete? | `vw_hist_coverage` |
| Best return for the risk? | `vw_hist_risk_return` |
| What did 100 become? | `vw_hist_growth_of_100` |
| How deep were the falls? | `vw_hist_drawdown` |
| Which asset type is riskier? | `vw_hist_asset_type_summary` |
| Return per year? | `vw_hist_yearly_return` |
| Which assets move together? | `vw_hist_correlation` |
| Weekday and month patterns? | `vw_hist_day_of_week`, `vw_hist_month_seasonality` |
| Behaviour in crises (2008, COVID-19, 2022)? | `vw_hist_crisis_returns` |
| Where is each asset today? | `vw_hist_latest` |
| Latest streamed prices | `vw_stream_latest_price`, `vw_stream_latest_day_move`, `vw_stream_price_history`, `vw_stream_daily_ohlc` |
| Streaming summary | `vw_stream_summary`, `vw_stream_activity` |
| Is the pipeline healthy? | `vw_stream_latency`, `vw_stream_status` |

Key formulas: CAGR is the compound growth `EXP(SUM(LN(1 + return)))` raised to `1 / years` minus one; annual volatility is the standard deviation of daily returns scaled by the square root of observations per year; correlation is the Pearson formula, computed on days when both assets have a return.

## Dashboard

**Market Command Center** has five pages: **Live** (streamed prices), **Performance** (growth, drawdown, yearly returns), **Risk** (risk vs return, correlation, crises, asset types), **Seasonality** (month and weekday) and **Pipeline Health** (latency, activity, data coverage). It includes a built-in guideline, an auto tour, full-screen mode and an Arabic and English switch. A `STALE` banner appears when the streamed data is old.

> Add the dashboard folder name and its start command here.

## Getting started

### Prerequisites

- Docker Desktop with the WSL2 backend (8 GB RAM or more recommended)
- MySQL 8.0 or newer running on the host machine
- A MySQL user that can connect from Docker (host `%` or the Docker network)
- Optional: a Gmail account with an app password for alerts

### Steps

1. **Clone and configure.**
   ```bash
   git clone <your-repo-url>
   cd <your-repo>
   cp .env.example .env      # then edit .env
   ```
2. **Download the MySQL driver** (`mysql-connector-j-<version>.jar`, from Maven Central) into `drivers/`.
3. **Create the database.** In MySQL, run `sql/01_Create_FinancialDW_Final.sql` once (it creates the database and tables).
4. **Start Airflow.**
   ```bash
   docker compose up -d
   ```
   Open `http://localhost:8080` and log in with the admin user created at initialization.
5. **Start Kafka and Spark.**
   ```bash
   docker compose -f docker-compose.streaming.yaml up -d
   docker compose -f docker-compose.streaming.yaml exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 --create --topic market-data --partitions 1 --replication-factor 1
   ```
   The topic is created once. Then restart Spark if it stopped: `docker compose -f docker-compose.streaming.yaml up -d spark`.
6. **Load the history.** In Airflow, trigger `historical_pipeline` once.
7. **Start streaming.** Switch on `market_streaming_pipeline` (DAGs start paused) and trigger it once to test.
8. **Create the analysis views.** Run `sql/05_Create_Analysis_Views.sql` and `sql/06_Create_Streaming_Views.sql`.
9. **Open the dashboard.**

## Day-to-day operation

- Stop everything: `docker compose stop` and `docker compose -f docker-compose.streaming.yaml stop`. Avoid `down -v`, which deletes volumes (Airflow history and Kafka data).
- Check Spark: `docker compose -f docker-compose.streaming.yaml logs --tail 30 spark` (look for `MICRO BATCH`).
- **STALE on the dashboard** means no new rows for a long time. Check that the machine was awake, the containers are running, and the last DAG run succeeded. Data missed while the system is down is not back-filled, because the producer only reads the latest bar.
- If Docker hangs on a limited machine, run `wsl --shutdown` and restart.

## Known limitations

- Everything runs on a single machine; streaming stops when the machine sleeps.
- The producer samples a 5-minute window every 3 hours, so streamed data is sparse and not back-filled.
- Streaming `Peak` and `Drawdown` start from the first streamed event, so they are not comparable with the historical ones.
- The batch volatility needs 20 returns; the streaming volatility is computed from as few as two.
- Dimensions are insert-only (no history of attribute changes).

## Roadmap

- Deploy on the cloud for continuous streaming
- More assets and higher-frequency data
- Align the volatility window between batch and stream
- Slowly changing dimensions (Type 2) for `DimAsset`
- Forecasting and portfolio simulation

## Disclaimer

This project is educational. Nothing here is investment advice, and past performance does not guarantee future results.
