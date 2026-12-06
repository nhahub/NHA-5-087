# Spark streaming job
# This program reads prices from Kafka, calculates some financial numbers,
# and saves them into a MySQL table called FactMarketTicks

import os
import json
import statistics

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    when,
    timestamp_seconds,
    current_timestamp,
    to_date,
    trim
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    DecimalType
)


# ----------------------------------------
# 1. settings for MySQL and Kafka
# ----------------------------------------

# we read the settings from environment variables
# the second value is the default if the variable is not found
MYSQL_HOST = os.getenv("MYSQL_HOST", "host.docker.internal")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DB = os.getenv("MYSQL_DATABASE", "FinancialDW")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")

MYSQL_TABLE = os.getenv("MYSQL_TABLE", "FactMarketTicks")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")

# the password is required, so stop if it is missing
if not MYSQL_PASSWORD:
    raise ValueError("Missing MYSQL_PASSWORD environment variable.")

# the address we use to connect to MySQL
JDBC_URL = (
    "jdbc:mysql://" + MYSQL_HOST + ":" + MYSQL_PORT + "/" + MYSQL_DB
    + "?useSSL=false&allowPublicKeyRetrieval=true"
    + "&serverTimezone=UTC&rewriteBatchedStatements=true"
)

JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"


# ----------------------------------------
# 2. start spark
# ----------------------------------------

spark = SparkSession.builder.appName("Financial-Streaming-Pipeline").getOrCreate()

# only show warnings and errors
spark.sparkContext.setLogLevel("WARN")


# ----------------------------------------
# 3. read the stream from Kafka
# ----------------------------------------

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "market-data")
    .option("startingOffsets", "latest")
    .load()
)


# ----------------------------------------
# 4. the shape of the json message
# ----------------------------------------

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("asset", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", DoubleType(), True)
])


# ----------------------------------------
# 5. change the kafka message to columns
# ----------------------------------------

# the message value comes as bytes, so we cast it to a string first
# then from_json changes the text into a struct
df_parsed = df.select(
    from_json(col("value").cast("string"), schema).alias("parsed"),
    col("timestamp").alias("kafka_timestamp")
)

# take every field out of the struct into its own column
# json_invalid is True when the json could not be read
df_final = df_parsed.select(
    col("parsed.event_id").alias("event_id"),
    col("parsed.asset").alias("asset"),
    col("parsed.symbol").alias("symbol"),
    col("parsed.price").alias("price"),
    col("parsed.timestamp").alias("timestamp"),
    col("parsed").isNull().alias("json_invalid"),
    col("kafka_timestamp")
)


# ----------------------------------------
# 6. check the quality of the data
# ----------------------------------------

# first we change the timestamp (seconds) to a real time
df_quality = df_final.withColumn("event_time", timestamp_seconds(col("timestamp")))

# then we mark every row as VALID or INVALID
# the first rule that matches wins
df_quality = df_quality.withColumn(
    "quality_status",
    when(col("json_invalid"), "INVALID")
    .when(col("event_id").isNull(), "INVALID")
    .when(trim(col("event_id")) == "", "INVALID")
    .when(col("asset").isNull(), "INVALID")
    .when(trim(col("asset")) == "", "INVALID")
    .when(col("symbol").isNull(), "INVALID")
    .when(trim(col("symbol")) == "", "INVALID")
    .when(col("price").isNull(), "INVALID")
    .when(col("price") <= 0, "INVALID")
    .when(col("timestamp").isNull(), "INVALID")
    .when(col("event_time").isNull(), "INVALID")
    .otherwise("VALID")
)

# and we write the reason why a row is not valid
df_quality = df_quality.withColumn(
    "quality_issue",
    when(col("json_invalid"), "INVALID_JSON")
    .when(col("event_id").isNull(), "MISSING_EVENT_ID")
    .when(trim(col("event_id")) == "", "EMPTY_EVENT_ID")
    .when(col("asset").isNull(), "MISSING_ASSET")
    .when(trim(col("asset")) == "", "EMPTY_ASSET")
    .when(col("symbol").isNull(), "MISSING_SYMBOL")
    .when(trim(col("symbol")) == "", "EMPTY_SYMBOL")
    .when(col("price").isNull(), "MISSING_PRICE")
    .when(col("price") <= 0, "INVALID_PRICE")
    .when(col("timestamp").isNull(), "MISSING_TIMESTAMP")
    .when(col("event_time").isNull(), "INVALID_TIMESTAMP")
    .otherwise("NONE")
)


# ----------------------------------------
# 7. find the type of every asset
# ----------------------------------------

df_transformed = df_quality.withColumn(
    "asset_type",
    when(col("asset") == "GOLD_OUNCE", "Commodity")
    .when(col("asset") == "BRENT_CRUDE_OIL", "Commodity")
    .when(col("asset") == "BITCOIN", "Cryptocurrency")
    .when(col("asset") == "USD_EGP", "Currency")
    .when(col("asset") == "SP500_INDEX", "Index")
    .otherwise("Stock")
)


# ----------------------------------------
# 8. load the saved state from the file
# ----------------------------------------

# the state remembers old prices for every asset
# so the program can continue after a restart
STATE_DIR = "/workspace/metrics_state"

# make the folder if it does not exist
os.makedirs(STATE_DIR, exist_ok=True)

STATE_FILE = os.path.join(STATE_DIR, "assets.json")

if os.path.exists(STATE_FILE):
    file = open(STATE_FILE, "r")
    metrics_state = json.load(file)
    file.close()
else:
    # no file yet, so we start empty
    metrics_state = {}


# ----------------------------------------
# 9. calculate the financial numbers
# ----------------------------------------

def calculate_metrics(row, state):
    # row is the new price, state is the saved history of this asset

    price = float(row["price"])

    previous_price = state["previous_price"]

    # return = how much the price changed since the last price
    if previous_price is not None:
        current_return = (price / previous_price) - 1
    else:
        current_return = None

    # peak = the highest price we have seen
    if price > state["peak"]:
        state["peak"] = price

    peak = state["peak"]

    # drawdown = how far the price is below the peak
    drawdown = (price / peak) - 1

    # save the new return and keep only the last 20
    if current_return is not None:
        state["returns"].append(current_return)

    state["returns"] = state["returns"][-20:]

    # volatility = how much the returns move (needs at least 2 returns)
    if len(state["returns"]) >= 2:
        volatility = statistics.pstdev(state["returns"])
    else:
        volatility = None

    # rolling return = compare with the oldest price in the last 10
    rolling_return = None

    if len(state["prices"]) >= 10:
        old_price = state["prices"][0]
        rolling_return = (price / old_price) - 1

    # save the new price and keep only the last 10
    state["prices"].append(price)
    state["prices"] = state["prices"][-10:]

    # remember this price for the next time
    state["previous_price"] = price

    return {
        "return": current_return,
        "volatility": volatility,
        "peak": peak,
        "drawdown": drawdown,
        "rolling_return": rolling_return
    }


# ----------------------------------------
# 10. the shape of our results table
# ----------------------------------------

metrics_schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("asset", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", DoubleType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("asset_type", StringType(), True),
    StructField("return", DoubleType(), True),
    StructField("volatility", DoubleType(), True),
    StructField("peak", DoubleType(), True),
    StructField("drawdown", DoubleType(), True),
    StructField("rolling_return", DoubleType(), True)
])


# ----------------------------------------
# 11. save the state to the file
# ----------------------------------------

def save_metrics_state(new_state):
    # we write to a temp file first
    # so the real file is never half written
    temp_file = STATE_FILE + ".tmp"

    file = open(temp_file, "w")
    json.dump(new_state, file)
    file.close()

    # now replace the old file with the new one
    os.replace(temp_file, STATE_FILE)


# ----------------------------------------
# 12. this function runs for every micro batch
# ----------------------------------------

def process_batch(batch_df, batch_id):

    global metrics_state

    print("\n===================================")
    print("MICRO BATCH: " + str(batch_id))
    print("===================================")

    # show the invalid rows
    invalid_df = batch_df.filter(col("quality_status") == "INVALID")

    print("\n========== INVALID RECORDS ==========")

    invalid_df.show(truncate=False)

    # keep only the valid rows and sort them
    valid_df = batch_df.filter(col("quality_status") == "VALID")
    valid_df = valid_df.orderBy("symbol", "timestamp")

    # bring the rows to python so we can loop over them
    rows = valid_df.collect()

    # make a copy of the state
    # we only replace the real state after MySQL write works
    batch_state = json.loads(json.dumps(metrics_state))

    results = []

    # go over every row one by one
    for row in rows:

        event_id = row["event_id"]
        symbol = row["symbol"]
        price = float(row["price"])

        # if this asset is new, make an empty state for it
        if symbol not in batch_state:
            batch_state[symbol] = {
                "previous_price": None,
                "peak": price,
                "returns": [],
                "prices": [],
                "processed_events": []
            }

        state = batch_state[symbol]

        # skip the event if we already did it before
        if event_id in state["processed_events"]:
            print("Duplicate Event Skipped: " + str(event_id))
            continue

        # calculate the numbers
        metrics = calculate_metrics(row, state)

        # remember that we did this event
        state["processed_events"].append(event_id)

        # build one result row
        one_result = {
            "event_id": event_id,
            "asset": row["asset"],
            "symbol": symbol,
            "price": price,
            "timestamp": float(row["timestamp"]),
            "event_time": row["event_time"],
            "kafka_timestamp": row["kafka_timestamp"],
            "asset_type": row["asset_type"],
            "return": metrics["return"],
            "volatility": metrics["volatility"],
            "peak": metrics["peak"],
            "drawdown": metrics["drawdown"],
            "rolling_return": metrics["rolling_return"]
        }

        results.append(one_result)

    # if there is nothing new, stop here
    if not results:
        print("No new valid events in this batch.")
        return

    # make a spark dataframe from our list
    result_df = spark.createDataFrame(results, schema=metrics_schema)

    print("\n========== FINANCIAL METRICS ==========")

    result_df.show(truncate=False)

    # ----------------------------------------
    # 13. read the dimension tables from MySQL
    # ----------------------------------------

    # DimAsset gives us the AssetKey
    # DimAsset is SCD Type 2, so one symbol can have old versions
    # we keep only the current version (IsCurrent = 1), one row per symbol
    dim_asset = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "DimAsset")
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .load()
        .filter(col("IsCurrent") == 1)
        .select(col("AssetKey"), col("Symbol").alias("AssetSymbol"))
    )

    # DimDate gives us the DateKey
    dim_date = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "DimDate")
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .load()
        .select("DateKey", "FullDate")
    )

    # ----------------------------------------
    # 14. get the date from the event time
    # ----------------------------------------

    result_df = result_df.withColumn("FullDate", to_date(col("event_time")))

    # ----------------------------------------
    # 15. find the AssetKey
    # ----------------------------------------

    result_df = result_df.alias("r").join(
        dim_asset.alias("a"),
        col("r.symbol") == col("a.AssetSymbol"),
        "left"
    )

    # ----------------------------------------
    # 16. find the DateKey
    # ----------------------------------------

    result_df = result_df.alias("r").join(
        dim_date.alias("d"),
        col("r.FullDate") == col("d.FullDate"),
        "left"
    )

    # ----------------------------------------
    # 17. check that we found all the keys
    # ----------------------------------------

    # rows with a missing AssetKey or DateKey are a problem
    unmatched_df = result_df.filter(
        col("r.AssetKey").isNull() | col("d.DateKey").isNull()
    )

    # limit(1) is faster than counting everything
    if unmatched_df.limit(1).count() > 0:

        print("ERROR: Dimension lookup failed.")

        unmatched_df.select(
            col("r.event_id"),
            col("r.symbol"),
            col("r.FullDate"),
            col("r.AssetKey"),
            col("d.DateKey")
        ).show(truncate=False)

        raise ValueError("Missing AssetKey or DateKey. MySQL write cancelled.")

    # ----------------------------------------
    # 18. make the data look like the fact table
    # ----------------------------------------

    fact_df = result_df.select(
        col("r.event_id").alias("EventId"),
        col("r.AssetKey").cast("int").alias("AssetKey"),
        col("d.DateKey").cast("int").alias("DateKey"),
        col("r.event_time").alias("EventTimestamp"),
        col("r.kafka_timestamp").alias("KafkaTimestamp"),
        col("r.price").cast(DecimalType(20, 8)).alias("Price"),
        col("r.return").cast(DecimalType(18, 10)).alias("ReturnValue"),
        col("r.volatility").cast(DecimalType(18, 10)).alias("Volatility"),
        col("r.peak").cast(DecimalType(20, 8)).alias("Peak"),
        col("r.drawdown").cast(DecimalType(18, 10)).alias("Drawdown"),
        col("r.rolling_return").cast(DecimalType(18, 10)).alias("RollingReturn"),
        current_timestamp().alias("LoadedAt")
    )

    # ----------------------------------------
    # 19. show the final data
    # ----------------------------------------

    print("\n========== FINAL FACT DATA ==========")

    fact_df.show(truncate=False)

    # ----------------------------------------
    # 20. write the data to MySQL
    # ----------------------------------------

    (
        fact_df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", MYSQL_TABLE)
        .option("user", MYSQL_USER)
        .option("password", MYSQL_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("batchsize", "1000")
        .mode("append")
        .save()
    )

    print("Successfully written " + str(len(results)) + " records to " + MYSQL_TABLE + ".")

    # ----------------------------------------
    # 21. save the state only after MySQL worked
    # ----------------------------------------

    save_metrics_state(batch_state)

    metrics_state = batch_state

    print("Metrics state saved successfully.")


# ----------------------------------------
# 22. start the streaming
# ----------------------------------------

query = (
    df_transformed.writeStream
    .foreachBatch(process_batch)
    .trigger(processingTime="10 seconds")
    .outputMode("append")
    .option("checkpointLocation", "/workspace/checkpoints/metrics-v2")
    .start()
)

# keep the program running
query.awaitTermination()
