import pandas as pd

# =====================================
# 1. Read data
# =====================================

df = pd.read_csv("all_assets.csv")

# =====================================
# 2. Prepare data
# =====================================

# convert Date column to real dates
df["Date"] = pd.to_datetime(df["Date"])

# sort by Ticker then Date
df = df.sort_values(["Ticker", "Date"])
df = df.reset_index(drop=True)

# =====================================
# 3. Asset mapping
# =====================================

asset_mapping = {
    "AMAZON":          {"asset": "Amazon",          "symbol": "AMZN",    "asset_type": "Stock"},
    "APPLE":           {"asset": "Apple",           "symbol": "AAPL",    "asset_type": "Stock"},
    "MICROSOFT":       {"asset": "Microsoft",       "symbol": "MSFT",    "asset_type": "Stock"},
    "NVIDIA":          {"asset": "Nvidia",          "symbol": "NVDA",    "asset_type": "Stock"},
    "META_STOCK":      {"asset": "Meta",            "symbol": "META",    "asset_type": "Stock"},
    "SP500_INDEX":     {"asset": "S&P 500",         "symbol": "^GSPC",   "asset_type": "Index"},
    "GOLD_OUNCE":      {"asset": "Gold",            "symbol": "GC=F",    "asset_type": "Commodity"},
    "BRENT_CRUDE_OIL": {"asset": "Brent Crude Oil", "symbol": "BZ=F",    "asset_type": "Commodity"},
    "USD_EGP":         {"asset": "USD/EGP",         "symbol": "EGP=X",   "asset_type": "Currency"},
    "BITCOIN":         {"asset": "Bitcoin",         "symbol": "BTC-USD", "asset_type": "Cryptocurrency"},
}

# =====================================
# 4. Create new columns
# =====================================

asset_list = []
symbol_list = []
type_list = []

# go through every ticker and get its info from the mapping
for ticker in df["Ticker"]:
    asset_list.append(asset_mapping[ticker]["asset"])
    symbol_list.append(asset_mapping[ticker]["symbol"])
    type_list.append(asset_mapping[ticker]["asset_type"])

df["asset"] = asset_list
df["symbol"] = symbol_list
df["asset_type"] = type_list

# =====================================
# 5. Validation
# =====================================

print("\nAfter Preparation:")
print(df.dtypes)

print("\nDate Range:")
print(df["Date"].min(), "to", df["Date"].max())

print("\nDuplicate Date-Ticker Rows:")
print(df.duplicated(subset=["Date", "Ticker"]).sum())

print("\nMissing Values:")
print(df.isnull().sum())

print("\nAssets Mapping:")
print(df[["Ticker", "asset", "symbol", "asset_type"]].drop_duplicates().to_string(index=False))

print("\nFinal Dataset Shape:")
print(df.shape)

print("\nFirst 10 Rows:")
print(df[["Date", "Ticker", "asset", "symbol", "asset_type", "Close"]].head(10))

# =====================================
# 6. Calculate financial metrics
# =====================================

# we calculate the metrics for each asset separately
# and put each result in this list
all_parts = []

for ticker in df["Ticker"].unique():

    # take only the rows of this asset
    part = df[df["Ticker"] == ticker].copy()

    # daily return
    part["return"] = part["Close"].pct_change()

    # volatility = std of the last 20 returns
    part["volatility"] = part["return"].rolling(window=20, min_periods=20).std(ddof=0)

    # highest price so far
    part["peak"] = part["Close"].cummax()

    # drawdown = how far the price is from its peak
    part["drawdown"] = part["Close"] / part["peak"] - 1

    # return over the last 10 rows
    part["rolling_return"] = part["Close"] / part["Close"].shift(10) - 1

    all_parts.append(part)

# put all assets back together in one table
df = pd.concat(all_parts)

# =====================================
# 7. Final dataset
# =====================================

final_columns = [
    "asset",
    "symbol",
    "Close",
    "Date",
    "asset_type",
    "return",
    "volatility",
    "peak",
    "drawdown",
    "rolling_return",
]

final_df = df[final_columns].copy()

# rename columns
final_df = final_df.rename(columns={"Close": "price", "Date": "timestamp"})

print("\nFinal Historical Dataset:")
print(final_df.head(25).to_string(index=False))

print("\nFinal Shape:")
print(final_df.shape)

print("\nFinal Columns:")
print(final_df.columns.tolist())

metric_columns = ["return", "volatility", "peak", "drawdown", "rolling_return"]

print("\nMissing Values in Metrics:")
print(final_df[metric_columns].isnull().sum())

print("\nMetrics Validation Per Asset:")
print(final_df.groupby(["asset", "symbol"])[metric_columns].agg(["count", "min", "max"]))

# =====================================
# 8. Export
# =====================================

output_file = "historical_market_data.csv"

final_df.to_csv(output_file, index=False)

print("\nHistorical ETL Completed Successfully!")
print("Output File:", output_file)
print("Total Records:", len(final_df))
print("Total Columns:", len(final_df.columns))