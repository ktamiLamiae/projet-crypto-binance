"""Génère un mock Silver « depth » (carnet d'ordres simplifié) pour Gold.

Schéma :
    symbol, event_time, best_bid, best_ask, bid_volume, ask_volume, ingestion_time

Le fichier généré est un Parquet local. Il est ensuite uploadé en Delta vers
s3a://lakehouse/mock/silver/depth par spark_jobs/upload_depth_mock.py.

Usage :
    python mocks/generate_depth_mock.py
"""
from __future__ import annotations

import argparse
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from generate_silver_mock import SCALE, SYMBOLS, _to_decimal

SCHEMA = pa.schema(
    [
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("best_bid", pa.decimal128(18, 8), nullable=False),
        pa.field("best_ask", pa.decimal128(18, 8), nullable=False),
        pa.field("bid_volume", pa.decimal128(18, 8), nullable=False),
        pa.field("ask_volume", pa.decimal128(18, 8), nullable=False),
        pa.field("ingestion_time", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def generate(silver_path: Path, step_seconds: int = 10, seed: int = 7) -> pa.Table:
    silver = pd.read_parquet(silver_path)
    rng = np.random.default_rng(seed)
    frames: list[pd.DataFrame] = []

    for symbol, (p0, qty_median, _) in SYMBOLS.items():
        trades = (
            silver.loc[silver["symbol"] == symbol, ["event_time", "price"]]
            .sort_values("event_time")
            .reset_index(drop=True)
        )
        if trades.empty:
            continue

        # commencer après le premier trade pour que merge_asof trouve toujours un prix
        start = trades["event_time"].min().ceil("s")
        end = trades["event_time"].max()
        times = pd.date_range(start, end, freq=f"{step_seconds}s", tz="UTC")
        book = pd.merge_asof(
            pd.DataFrame({"event_time": times}),
            trades,
            on="event_time",
            direction="backward",
        )
        n = len(book)

        # spread relatif entre 1 et 5 points de base
        spread_bps = rng.uniform(1.0, 5.0, n)
        spread = book["price"].to_numpy(float) * spread_bps / 10_000.0
        best_bid = book["price"].to_numpy(float) - spread / 2.0
        best_ask = book["price"].to_numpy(float) + spread / 2.0

        # volumes au meilleur niveau : log-normaux et déséquilibrés selon le symbole
        base_volume = max(qty_median * 50.0, 1.0)
        bid_volume = rng.lognormal(mean=np.log(base_volume), sigma=0.55, size=n)
        ask_volume = rng.lognormal(mean=np.log(base_volume), sigma=0.55, size=n)

        ingestion_time = book["event_time"] + pd.to_timedelta(
            rng.integers(30, 500, n), unit="ms"
        )

        frames.append(
            pd.DataFrame(
                {
                    "symbol": symbol,
                    "event_time": book["event_time"],
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "bid_volume": bid_volume,
                    "ask_volume": ask_volume,
                    "ingestion_time": ingestion_time,
                }
            )
        )

    df = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["event_time", "symbol"], kind="stable")
        .reset_index(drop=True)
    )

    arrays = [
        pa.array(df["symbol"].astype(str).to_numpy(), type=pa.string()),
        pa.array(
            df["event_time"].dt.tz_convert("UTC").dt.as_unit("us"),
            type=pa.timestamp("us", tz="UTC"),
        ),
        _to_decimal(df["best_bid"].to_numpy(np.float64)),
        _to_decimal(df["best_ask"].to_numpy(np.float64)),
        _to_decimal(df["bid_volume"].to_numpy(np.float64)),
        _to_decimal(df["ask_volume"].to_numpy(np.float64)),
        pa.array(
            df["ingestion_time"].dt.tz_convert("UTC").dt.as_unit("us"),
            type=pa.timestamp("us", tz="UTC"),
        ),
    ]
    return pa.Table.from_arrays(arrays, schema=SCHEMA)


def validate(table: pa.Table) -> None:
    df = table.to_pandas()
    errors: list[str] = []
    if df.empty:
        errors.append("table vide")
    if set(df["symbol"].unique()) - set(SYMBOLS):
        errors.append("symboles inattendus")
    if (df["best_bid"] >= df["best_ask"]).any():
        errors.append("best_bid >= best_ask")
    for col in ("best_bid", "best_ask", "bid_volume", "ask_volume"):
        if (df[col] <= 0).any():
            errors.append(f"{col} <= 0")
    if (df["ingestion_time"] < df["event_time"]).any():
        errors.append("ingestion_time antérieure à event_time")
    if errors:
        raise ValueError("Mock depth invalide : " + " ; ".join(errors))


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère mocks/silver_depth.parquet")
    parser.add_argument("--silver", type=Path, default=Path(__file__).parent / "silver_trades.parquet")
    parser.add_argument("--step-seconds", type=int, default=10)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", type=Path, default=Path(__file__).parent / "silver_depth.parquet")
    args = parser.parse_args()

    if not args.silver.exists():
        raise FileNotFoundError(
            f"{args.silver} introuvable : lance d'abord python mocks/generate_silver_mock.py"
        )

    table = generate(args.silver, args.step_seconds, args.seed)
    validate(table)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, args.out, compression="snappy", coerce_timestamps="us")

    df = table.to_pandas()
    print(f"OK  {args.out}  ({len(df):,} lignes, {args.out.stat().st_size / 1024:.0f} Kio)")
    print(f"    période : {df.event_time.min()} -> {df.event_time.max()}")
    print(f"    symboles: {', '.join(f'{k}={v:,}' for k, v in df.symbol.value_counts().sort_index().items())}")
    print(table.schema)


if __name__ == "__main__":
    main()
