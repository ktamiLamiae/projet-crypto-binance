"""Télécharge des klines Binance réelles (API publique) vers un Parquet local.

Les klines 1 minute sont une source réelle et légère pour entraîner le modèle
sur un historique long. Elles contiennent OHLC, volumes, nombre de trades et
volume acheteur agressif (taker buy), ce qui suffit à construire une table
Gold compatible avec le pipeline ML M2.

Exemple :
  python scripts/fetch_binance_klines.py --days 60 --output data/binance_klines_1m.parquet
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

DEFAULT_SYMBOLS = "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT"
API_URL = "https://api.binance.com/api/v3/klines"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Télécharger des klines Binance réelles")
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    parser.add_argument("--days", type=int, default=60)
    parser.add_argument("--interval", default="1m")
    parser.add_argument("--output", default="data/binance_klines_1m.parquet")
    parser.add_argument("--end-utc", default=None, help="Fin ISO UTC (optionnel)")
    return parser.parse_args()


def get_json(session: requests.Session, params: dict, attempt: int = 0):
    try:
        response = session.get(API_URL, params=params, timeout=30)
        if response.status_code == 429:
            wait = int(response.headers.get("Retry-After", "5"))
            time.sleep(wait)
            return get_json(session, params, attempt + 1)
        response.raise_for_status()
        return response.json()
    except Exception:
        if attempt >= 5:
            raise
        time.sleep(2 ** attempt)
        return get_json(session, params, attempt + 1)


def main() -> None:
    args = parse_args()
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if args.end_utc:
        end_dt = pd.Timestamp(args.end_utc, tz="UTC")
        end_ms = int(end_dt.value // 1_000_000) - 1
    else:
        # Termine à la fin de la dernière minute complète.
        now_ms = int(time.time() * 1000)
        end_ms = (now_ms // 60_000) * 60_000 - 1

    start_ms = ((end_ms + 1 - args.days * 86_400_000) // 60_000) * 60_000
    print(f"Période UTC : {datetime.fromtimestamp(start_ms / 1000, timezone.utc)} -> "
          f"{datetime.fromtimestamp(end_ms / 1000, timezone.utc)}")
    print(f"Symboles : {', '.join(symbols)} | intervalle : {args.interval}")

    session = requests.Session()
    session.headers.update({"User-Agent": "projet-bigdata-binance-m2/1.0"})

    frames = []
    for symbol in symbols:
        cursor = start_ms
        rows = []
        calls = 0
        while cursor <= end_ms:
            params = {
                "symbol": symbol,
                "interval": args.interval,
                "startTime": cursor,
                "endTime": end_ms,
                "limit": 1000,
            }
            data = get_json(session, params)
            calls += 1
            if not data:
                break
            rows.extend(data)
            next_cursor = int(data[-1][0]) + 60_000
            if next_cursor <= cursor:
                break
            cursor = next_cursor
            if calls % 20 == 0:
                print(f"  {symbol}: {calls} appels, {len(rows):,} bougies")
            time.sleep(0.08)

        columns = [
            "open_time", "open", "high", "low", "close", "volume",
            "close_time", "quote_volume", "trade_count",
            "taker_buy_base_volume", "taker_buy_quote_volume", "ignore",
        ]
        frame = pd.DataFrame(rows, columns=columns)
        frame["symbol"] = symbol
        frame["open_time"] = pd.to_datetime(frame["open_time"], unit="ms", utc=True).dt.tz_localize(None)
        frame["close_time"] = pd.to_datetime(frame["close_time"], unit="ms", utc=True).dt.tz_localize(None)
        for col in ("open", "high", "low", "close", "volume", "quote_volume",
                    "taker_buy_base_volume", "taker_buy_quote_volume"):
            frame[col] = pd.to_numeric(frame[col])
        frame["trade_count"] = pd.to_numeric(frame["trade_count"], errors="coerce").astype("Int64")
        frame = frame.drop(columns=["ignore"]).drop_duplicates(["symbol", "open_time"])
        frames.append(frame)
        print(f"{symbol}: {len(frame):,} bougies, {calls} appels")

    result = pd.concat(frames, ignore_index=True).sort_values(["symbol", "open_time"])
    result = result.rename(columns={
        "open": "open_price", "high": "high_price", "low": "low_price", "close": "close_price",
        "volume": "base_volume",
    })
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    result.to_parquet(args.output, index=False)
    print(f"Écrit : {args.output} ({len(result):,} lignes)")
    print(result.groupby("symbol").agg(
        lignes=("open_time", "count"), debut=("open_time", "min"), fin=("open_time", "max")
    ).to_string())


if __name__ == "__main__":
    main()
