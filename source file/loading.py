
import os
import pandas as pd
import pymysql

# the CSV file must be in the same folder as this script
script_folder = os.path.dirname(os.path.abspath(__file__))
CSV_FILE = os.path.join(script_folder, "historical_market_data.csv")

# how many rows we insert in one batch
BATCH_SIZE = 1000

# expected number of rows (write "auto" in EXPECTED_RECORDS to skip this check)
expected_text = os.getenv("EXPECTED_RECORDS", "59506")

if expected_text.lower() == "auto":
    EXPECTED_RECORDS = None
else:
    EXPECTED_RECORDS = int(expected_text)


def get_connection_settings():
    # read the MySQL settings from environment variables (.env file)
    password = os.getenv("MYSQL_PASSWORD")

    if not password:
        raise RuntimeError("MYSQL_PASSWORD is not set. Add it to the .env file.")

    settings = {
        "host": os.getenv("MYSQL_HOST", "mysql"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "finance_user"),
        "password": password,
        "database": os.getenv("MYSQL_DB", "FinancialDW"),
        "charset": "utf8mb4",
        "connect_timeout": 30,
    }
    return settings


# 1. Load CSV
def load_csv():
    print("\n[1] Loading historical CSV...")

    # make sure the file exists
    if not os.path.exists(CSV_FILE):
        raise FileNotFoundError("CSV file not found: " + CSV_FILE)

    df = pd.read_csv(CSV_FILE)
    print("Dataset Shape:", df.shape)

    return df



# 2. Validate data
def validate_dataset(df):
    print("\n[2] Validating dataset...")

    # all these columns must exist
    expected_columns = ["asset", "symbol", "price", "timestamp", "asset_type",
                        "return", "volatility", "peak", "drawdown", "rolling_return"]

    missing_columns = []
    for col in expected_columns:
        if col not in df.columns:
            missing_columns.append(col)

    if len(missing_columns) > 0:
        raise ValueError("Missing columns: " + str(missing_columns))

    # check number of rows
    if EXPECTED_RECORDS is None:
        if len(df) == 0:
            raise ValueError("The dataset is empty.")
    elif len(df) != EXPECTED_RECORDS:
        raise ValueError("Expected " + str(EXPECTED_RECORDS) + " records, found " + str(len(df)))

    # these columns can not have empty values
    required_columns = ["asset", "symbol", "price", "timestamp", "asset_type", "peak", "drawdown"]

    if df[required_columns].isnull().any().any():
        raise ValueError("Required columns contain NULL values.")

    # convert timestamp to date
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="raise")

    # convert money columns to numbers
    numeric_columns = ["price", "return", "volatility", "peak", "drawdown", "rolling_return"]

    for col in numeric_columns:
        df[col] = pd.to_numeric(df[col], errors="raise")

    # same symbol + same date should not appear twice
    duplicate_count = df.duplicated(subset=["symbol", "timestamp"]).sum()

    if duplicate_count > 0:
        raise ValueError("Found " + str(duplicate_count) + " duplicate records.")

    print("\nIndicator NULL values:")
    print(df[["return", "volatility", "rolling_return"]].isnull().sum())

    print("\nValidation successful.")

    return df


# =========================================================
# 3. Prepare records for MySQL
# =========================================================

def number_or_none(value):
    # empty value (NaN) becomes None, so MySQL stores NULL
    if pd.isnull(value):
        return None
    return float(value)


def prepare_records(df):
    print("\n[3] Preparing SQL records...")

    records = []

    # make one tuple for every row, in the same order as the INSERT query
    for index, row in df.iterrows():
        record = (
            str(row["asset"]),                 # AssetName
            str(row["symbol"]),                # Symbol
            str(row["asset_type"]),            # AssetType
            number_or_none(row["price"]),      # Price
            row["timestamp"].date(),           # MarketDate
            number_or_none(row["return"]),     # ReturnValue
            number_or_none(row["volatility"]), # Volatility
            number_or_none(row["peak"]),       # Peak
            number_or_none(row["drawdown"]),   # Drawdown
            number_or_none(row["rolling_return"]),  # RollingReturn
        )
        records.append(record)

    print("Prepared Records:", len(records))

    return records


# =========================================================
# 4. Connect to MySQL
# =========================================================

def create_connection():
    print("\n[4] Connecting to MySQL...")

    settings = get_connection_settings()
    connection = pymysql.connect(**settings, autocommit=False)

    print("Connection successful.")

    return connection


# =========================================================
# 5. Load data into staging table
# =========================================================

def load_to_staging(connection, records):
    cursor = connection.cursor()

    try:
        print("\n[5] Checking staging table...")

        # the table must be empty, so we don't load the data twice
        cursor.execute("SELECT COUNT(*) FROM StgHistoricalMarketData")
        existing_count = cursor.fetchone()[0]

        if existing_count > 0:
            raise ValueError("Staging table already contains " + str(existing_count)
                             + " records. Loading stopped.")

        insert_query = """
            INSERT INTO StgHistoricalMarketData
            (
                AssetName,
                Symbol,
                AssetType,
                Price,
                MarketDate,
                ReturnValue,
                Volatility,
                Peak,
                Drawdown,
                RollingReturn
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """

        total_records = len(records)

        print("\n[6] Starting batch insertion...")

        # insert 1000 rows at a time
        start = 0
        while start < total_records:
            batch = records[start:start + BATCH_SIZE]

            cursor.executemany(insert_query, batch)

            start = start + len(batch)
            print("Inserted", start, "/", total_records)

        # check that all rows were inserted
        cursor.execute("SELECT COUNT(*) FROM StgHistoricalMarketData")
        inserted_count = cursor.fetchone()[0]

        if inserted_count != total_records:
            raise ValueError("Expected " + str(total_records) + ", found " + str(inserted_count))

        # save the changes only if everything is correct
        connection.commit()

        print("\nLoading completed successfully.")
        print("Total Inserted:", inserted_count)

    except Exception:
        # if anything fails, undo all changes
        connection.rollback()
        print("\nLoading failed. Transaction rolled back.")
        raise

    finally:
        cursor.close()


# =========================================================
# 6. Main
# =========================================================

def main():
    connection = None

    try:
        df = load_csv()
        df = validate_dataset(df)
        records = prepare_records(df)

        connection = create_connection()
        load_to_staging(connection, records)

        print("\n" + "=" * 60)
        print("HISTORICAL ETL COMPLETED SUCCESSFULLY")
        print("=" * 60)

    except Exception as error:
        print("\nETL ERROR:")
        print(error)
        raise

    finally:
        # always close the connection
        if connection is not None:
            connection.close()
            print("\nDatabase connection closed.")


if __name__ == "__main__":
    main()