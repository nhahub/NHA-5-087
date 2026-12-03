
# SCRIPT: extraction.py
# PURPOSE: Download the last 20 years of daily prices from
#          Yahoo Finance and save them as all_assets.csv
#          (the input of transformation.py)


import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import yfinance as yf


# Same 10 assets used by the streaming producer

TICKERS = {
    "GOLD_OUNCE": "GC=F",
    "USD_EGP": "EGP=X",
    "BITCOIN": "BTC-USD",
    "SP500_INDEX": "^GSPC",
    "META_STOCK": "META",
    "MICROSOFT": "MSFT",
    "AMAZON": "AMZN",
    "BRENT_CRUDE_OIL": "BZ=F",
    "NVIDIA": "NVDA",
    "APPLE": "AAPL",
}

YEARS_BACK = 20


OUTPUT_FILE = Path(__file__).resolve().parent / "all_assets.csv"


# 2. DOWNLOAD ONE ASSET

def download_asset(name, symbol, start, end):
    """Download the daily prices of one asset and return them as a table."""

    # Ask Yahoo Finance for the daily prices
    data = yf.Ticker(symbol).history(start=start, end=end, interval="1d")

    # Stop if Yahoo sent nothing back
    if data.empty:
        raise ValueError(f"{name} ({symbol}): Yahoo returned no data.")

    # The dates come with a time zone. Remove the time zone.
    dates = pd.to_datetime(data.index)
    if dates.tz is not None:
        dates = dates.tz_localize(None)

    # Put the date and the asset name as the first two columns
    data = data.reset_index(drop=True)
    data.insert(0, "Date", dates.strftime("%Y-%m-%d"))
    data.insert(1, "Ticker", name)

    # Remove rows without a closing price
    data = data.dropna(subset=["Close"])

    # Remove repeated rows (same date and same asset)
    data = data.drop_duplicates(subset=["Date", "Ticker"])

    # Keep only the columns we need
    return data[["Date", "Ticker", "Open", "High", "Low", "Close", "Volume"]]


def main():

    # Yahoo's "end" date is not included, so we use tomorrow to get today
    end = date.today() + timedelta(days=1)
    start = date.today() - timedelta(days=365 * YEARS_BACK)

    print(f"Downloading {start} to {date.today()} for {len(TICKERS)} assets...")

    # Download the assets one by one and collect the tables in a list
    tables = []

    for name, symbol in TICKERS.items():
        table = download_asset(name, symbol, start.isoformat(), end.isoformat())

        print(f"{name:<16} {symbol:<10} rows: {len(table)}")

        tables.append(table)

        # Wait one second between requests to be gentle with Yahoo
        time.sleep(1)

    # Join all the tables into one and save it as CSV
    all_assets = pd.concat(tables, ignore_index=True)
    all_assets.to_csv(OUTPUT_FILE, index=False)

    print("\nExtraction completed successfully.")
    print("Output File:", OUTPUT_FILE)
    print("Total Records:", len(all_assets))


if __name__ == "__main__":
    main()