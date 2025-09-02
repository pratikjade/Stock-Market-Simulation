import yfinance as yf
import json
import time
import pandas as pd
import numpy as np
from kafka import KafkaProducer
import traceback

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    # api_version=(3, 6, 2)  # Match Kafka broker version
)


TICKER = "TATAMOTORS.NS"

def fetch_and_stream():
    while True:
        try:
            df = yf.download(TICKER, interval="1m", period="1d", auto_adjust=False)
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(0)
            if df.empty:
                print("⚠️ No data returned from Yahoo Finance.")
            else:
                latest = df.tail(1).reset_index()

                if latest.empty:
                    print("⚠️ No latest row to send.")
                else:
                    row = latest.iloc[0]   # first (and only) row
                    # Convert timestamp safely
                    ts = int(latest["Datetime"].iloc[0].timestamp() * 1000)

                    data = {
                        "ticker": TICKER,
                        "timestamp": ts,
                        "open": float(row["Open"]) if not np.isnan(row["Open"]) else None,
                        "high": float(row["High"]) if not np.isnan(row["High"]) else None,
                        "low": float(row["Low"]) if not np.isnan(row["Low"]) else None,
                        "close": float(row["Close"]) if not np.isnan(row["Close"]) else None,
                        "volume": int(row["Volume"]) if not np.isnan(row["Volume"]) else 0
                    }

                    producer.send("ticks.raw", value=data)
                    print(f"✅ Sent: {data}")
        except Exception:
            print("⚠️ Full error:")
            traceback.print_exc()

        time.sleep(30)

if __name__ == "__main__":
    fetch_and_stream()