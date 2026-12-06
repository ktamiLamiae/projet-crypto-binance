"""Génère des données factices aux schémas de contracts/schemas.md.

    pip install pandas numpy pyarrow
    python mocks/generate_mocks.py

- silver_trades.parquet : utilisé par le Membre 2 dès le Jour 1
- gold_metrics.parquet  : utilisé par le Membre 3 dès le Jour 1
Si un schéma change, mettre à jour contracts/schemas.md ET ce script.
"""
from pathlib import Path

import numpy as np
import pandas as pd

OUT = Path(__file__).parent
SYMBOLS = {"BTCUSDT": 65000.0, "ETHUSDT": 3300.0, "BNBUSDT": 580.0}
N_TRADES_PER_SYMBOL = 20_000
START = pd.Timestamp("2025-01-01 00:00:00", tz="UTC")
rng = np.random.default_rng(42)


def make_silver() -> pd.DataFrame:
    frames = []
    for i, (sym, p0) in enumerate(SYMBOLS.items()):
        n = N_TRADES_PER_SYMBOL
        # marche aléatoire : ~1 trade / 2 s en moyenne
        gaps = rng.exponential(2.0, n)
        ts = START + pd.to_timedelta(np.cumsum(gaps), unit="s")
        price = p0 * np.exp(np.cumsum(rng.normal(0, 0.0002, n)))
        qty = rng.lognormal(mean=-3.0, sigma=1.0, size=n)
        frames.append(pd.DataFrame({
            "trade_id": np.arange(n) + i * 10_000_000,
            "symbol": sym,
            "price": price.round(2),
            "quantity": qty.round(6),
            "quote_qty": (price * qty).round(4),
            "trade_time": ts,
            "is_buyer_maker": rng.random(n) < 0.5,
            "ingestion_ts": ts + pd.to_timedelta(rng.integers(5, 500, n), unit="ms"),
            "source": "binance_ws_mock",
        }))
    return pd.concat(frames, ignore_index=True).sort_values("trade_time").reset_index(drop=True)


def make_gold(silver: pd.DataFrame) -> pd.DataFrame:
    s = silver.copy()
    s["window_start"] = s["trade_time"].dt.floor("1min")
    s["pq"] = s["price"] * s["quantity"]
    s["buy_vol"] = np.where(~s["is_buyer_maker"], s["quantity"], 0.0)
    g = s.groupby(["symbol", "window_start"])
    gold = g.agg(
        open=("price", "first"), high=("price", "max"), low=("price", "min"),
        close=("price", "last"), volume=("quantity", "sum"),
        trade_count=("trade_id", "count"), pq=("pq", "sum"),
        buy_vol=("buy_vol", "sum"), volatility=("price", "std"),
    ).reset_index()
    gold["window_end"] = gold["window_start"] + pd.Timedelta(minutes=1)
    gold["vwap"] = gold["pq"] / gold["volume"]
    gold["buy_sell_ratio"] = gold["buy_vol"] / (gold["volume"] - gold["buy_vol"]).replace(0, np.nan)
    gold["volatility"] = gold["volatility"].fillna(0.0)
    gold = gold.sort_values(["symbol", "window_start"])
    gold["return_1m"] = gold.groupby("symbol")["close"].pct_change().fillna(0.0)
    # cible ML : le prix monte-t-il à la minute suivante ?
    gold["label_up_next"] = (gold.groupby("symbol")["close"].shift(-1) > gold["close"]).astype("Int64")
    cols = ["symbol", "window_start", "window_end", "open", "high", "low", "close",
            "volume", "vwap", "trade_count", "volatility", "buy_sell_ratio",
            "return_1m", "label_up_next"]
    return gold[cols].reset_index(drop=True)


if __name__ == "__main__":
    silver = make_silver()
    gold = make_gold(silver)
    silver.to_parquet(OUT / "silver_trades.parquet", index=False)
    gold.to_parquet(OUT / "gold_metrics.parquet", index=False)
    print(f"silver_trades.parquet : {len(silver):,} lignes")
    print(f"gold_metrics.parquet  : {len(gold):,} lignes")
