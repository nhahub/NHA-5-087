# Yahoo Finance to Kafka producer
# This program gets prices from Yahoo Finance and sends them to Kafka

import json
import logging
import os
import time

# hide the yfinance error messages
logging.getLogger("yfinance").setLevel(logging.CRITICAL)


# the 10 assets we want to watch
# name on the left, yahoo symbol on the right
TOP_10_TICKERS = {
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


# this function reads the file that has the last bar we sent
def load_state(path):
    # check if the file exists
    if os.path.exists(path):
        file = open(path, "r")
        data = json.load(file)
        file.close()
        return data
    else:
        # file not found, so we start with an empty dictionary
        return {}


# this function saves the last bar we sent into the file
def save_state(path, state):
    file = open(path, "w")
    json.dump(state, file)
    file.close()


# this function changes the data to json bytes so kafka can send it
def to_json_bytes(data):
    text = json.dumps(data)
    return text.encode("utf-8")


def produce(
    bootstrap_servers,
    topic="market-data",
    duration_minutes=5,
    interval_seconds=15,
    state_file="producer_state.json",
):
    # this function gets the prices every few seconds and sends the new ones to kafka
    # if duration_minutes is None it runs until the user presses Ctrl+C
    # at the end it returns how many messages were sent

    # imported here (inside the function) like the original code
    import yfinance as yf
    from kafka import KafkaProducer

    # make a Ticker object for every asset
    tickers = {}
    for name in TOP_10_TICKERS:
        symbol = TOP_10_TICKERS[name]
        tickers[name] = yf.Ticker(symbol)

    # connect to kafka
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=to_json_bytes,
    )

    # load the last bars we sent before
    last_bar = load_state(state_file)

    # counter for the messages we sent
    sent = 0

    # find the time when we should stop
    end_time = None
    if duration_minutes is not None:
        end_time = time.time() + duration_minutes * 60

    print("Starting Kafka Producer -> " + str(bootstrap_servers) + " | topic: " + topic)

    try:
        # keep running until we break out of the loop
        while True:

            # go over every asset one by one
            for name in TOP_10_TICKERS:
                symbol = TOP_10_TICKERS[name]

                try:
                    # get today's data, one row for every minute
                    df = tickers[name].history(period="1d", interval="1m")

                    # if there is no data, go to the next asset
                    if df.empty:
                        print(name, ": No Data")
                        continue

                    # get the time of the last row
                    bar_time = str(df.index[-1])

                    # if we already sent this bar, skip it
                    # (market is closed or no new minute yet)
                    if last_bar.get(name) == bar_time:
                        continue

                    # the time right now
                    event_timestamp = time.time()

                    # build the message
                    market_data = {
                        "event_id": symbol + "_" + str(round(event_timestamp, 6)),
                        "asset": name,
                        "symbol": symbol,
                        "price": float(df["Close"].iloc[-1]),
                        "timestamp": event_timestamp,
                    }

                    # send it and wait for kafka to confirm
                    # so we only save the bar if it really arrived
                    future = producer.send(topic, value=market_data)
                    future.get(timeout=10)

                    # remember this bar and count the message
                    last_bar[name] = bar_time
                    sent = sent + 1

                    print("Sent:", market_data)

                except Exception as e:
                    # if anything goes wrong with this asset, print it and continue
                    print(name, ": Error:", e)

            # send everything that is waiting and save our progress
            producer.flush()
            save_state(state_file, last_bar)

            # check if it is time to stop
            if end_time is not None:
                if time.time() + interval_seconds >= end_time:
                    break

            # wait before the next round
            time.sleep(interval_seconds)

    except KeyboardInterrupt:
        # the user pressed Ctrl+C
        print("\nProducer stopped by user.")

    finally:
        # always close the connection at the end
        producer.close()

    print("Producer finished. Events sent: " + str(sent))

    return sent


# this part runs only when we run the file directly from the terminal
if __name__ == "__main__":
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    produce(
        bootstrap_servers=servers,
        duration_minutes=None,
    )