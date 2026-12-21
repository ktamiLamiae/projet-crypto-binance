"""Génère le mock Silver (contrat Membre 1) — 50 000 trades réalistes.

Schéma exact attendu par la couche Gold / ML :
    trade_id        long
    symbol          string   (BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT)
    price           decimal(18,8)
    quantity        decimal(18,8)
    quote_volume    decimal(18,8)
    is_buyer_maker  boolean
    event_time      timestamp (UTC)
    ingestion_time  timestamp (UTC)

Usage :
    python mocks/generate_silver_mock.py
    python mocks/generate_silver_mock.py --rows 50000 --seed 42
    python mocks/generate_silver_mock.py --out mocks/silver_trades.parquet

Le fichier produit est un Parquet local. L'upload Delta vers MinIO est fait
par spark_jobs/upload_silver_mock.py (voir scripts/step1_mock_to_minio.ps1).
"""
from __future__ import annotations

import argparse
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SCALE = Decimal("0.00000001")  # 8 décimales
SYMBOLS = {
    # symbole : (prix initial, quantité médiane, volatilité par trade)
    "BTCUSDT": (96_000.0, 0.0020, 0.00006),
    "ETHUSDT": (3_300.0, 0.0800, 0.00009),
    "BNBUSDT": (700.0, 0.3500, 0.00011),
    "SOLUSDT": (190.0, 1.6000, 0.00018),
}
START = pd.Timestamp("2025-01-01 00:00:00", tz="UTC")
MEAN_INTERARRIVAL_S = 2.0  # ~0,5 trade/s : assez lent pour obtenir des bougies 1 min exploitables

SCHEMA = pa.schema(
    [
        pa.field("trade_id", pa.int64(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("price", pa.decimal128(18, 8), nullable=False),
        pa.field("quantity", pa.decimal128(18, 8), nullable=False),
        pa.field("quote_volume", pa.decimal128(18, 8), nullable=False),
        pa.field("is_buyer_maker", pa.bool_(), nullable=False),
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingestion_time", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def _to_decimal(values: np.ndarray) -> pa.Array:
    """Convertit des floats en decimal128(18,8) sans passer par un cast implicite."""
    return pa.array(
        [Decimal(f"{v:.8f}").quantize(SCALE) for v in values],
        type=pa.decimal128(18, 8),
    )


def _rows_for(total: int, n_symbols: int) -> list[int]:
    base, rem = divmod(total, n_symbols)
    return [base + (1 if i < rem else 0) for i in range(n_symbols)]


def generate(rows: int = 50_000, seed: int = 42) -> pa.Table:
    rng = np.random.default_rng(seed)
    frames: list[pd.DataFrame] = []

    for i, (symbol, (p0, qty_median, vol)) in enumerate(SYMBOLS.items()):
        n = _rows_for(rows, len(SYMBOLS))[i]
        gaps = rng.exponential(MEAN_INTERARRIVAL_S, n)
        event_time = START + pd.to_timedelta(np.cumsum(gaps), unit="s")

        # marche aléatoire log-normale : les prix restent strictement positifs
        log_returns = rng.normal(0.0, vol, n)
        price = p0 * np.exp(np.cumsum(log_returns))

        # volumes log-normaux autour d'une médiane propre à chaque paire
        quantity = rng.lognormal(mean=np.log(qty_median), sigma=0.9, size=n)
        # Arrondir AVANT de calculer quote_volume pour que le notionnel soit
        # exactement price × quantity au centième de satoshi près.
        price = np.round(price, 8)
        quantity = np.round(quantity, 8)
        quote_volume = price * quantity

        # délai réseau/ingestion réaliste entre 20 ms et 1,2 s
        ingestion_delay_ms = rng.integers(20, 1_200, n)
        ingestion_time = event_time + pd.to_timedelta(ingestion_delay_ms, unit="ms")

        frames.append(
            pd.DataFrame(
                {
                    "trade_id": np.arange(n, dtype=np.int64) + i * 10_000_000,
                    "symbol": symbol,
                    "price": price,
                    "quantity": quantity,
                    "quote_volume": quote_volume,
                    "is_buyer_maker": rng.random(n) < 0.48,
                    "event_time": event_time,
                    "ingestion_time": ingestion_time,
                }
            )
        )

    df = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["event_time", "symbol", "trade_id"], kind="stable")
        .reset_index(drop=True)
    )

    arrays = [
        pa.array(df["trade_id"].to_numpy(np.int64), type=pa.int64()),
        pa.array(df["symbol"].astype(str).to_numpy(), type=pa.string()),
        _to_decimal(df["price"].to_numpy(np.float64)),
        _to_decimal(df["quantity"].to_numpy(np.float64)),
        _to_decimal(df["quote_volume"].to_numpy(np.float64)),
        pa.array(df["is_buyer_maker"].to_numpy(bool), type=pa.bool_()),
        pa.array(
            df["event_time"].dt.tz_convert("UTC").dt.as_unit("us"),
            type=pa.timestamp("us", tz="UTC"),
        ),
        pa.array(
            df["ingestion_time"].dt.tz_convert("UTC").dt.as_unit("us"),
            type=pa.timestamp("us", tz="UTC"),
        ),
    ]
    return pa.Table.from_arrays(arrays, schema=SCHEMA)


def validate(table: pa.Table, expected_rows: int) -> None:
    df = table.to_pandas()
    errors: list[str] = []
    if len(df) != expected_rows:
        errors.append(f"{len(df)} lignes au lieu de {expected_rows}")
    if df["trade_id"].duplicated().any():
        errors.append("trade_id non unique")
    if set(df["symbol"].unique()) - set(SYMBOLS):
        errors.append("symboles inattendus")
    for col in ("price", "quantity", "quote_volume"):
        if (df[col] <= 0).any():
            errors.append(f"{col} <= 0")
    if df[["price", "quantity", "quote_volume", "event_time", "ingestion_time"]].isna().any().any():
        errors.append("valeurs nulles")
    if (df["ingestion_time"] < df["event_time"]).any():
        errors.append("ingestion_time antérieure à event_time")
    if errors:
        raise ValueError("Mock invalide : " + " ; ".join(errors))


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère mocks/silver_trades.parquet")
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=Path(__file__).parent / "silver_trades.parquet")
    args = parser.parse_args()

    if args.rows <= 0:
        parser.error("--rows doit être > 0")

    table = generate(args.rows, args.seed)
    validate(table, args.rows)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, args.out, compression="snappy", coerce_timestamps="us")

    df = table.to_pandas()
    print(f"OK  {args.out}  ({len(df):,} lignes, {args.out.stat().st_size / 1024:.0f} Kio)")
    print(f"    période   : {df.event_time.min()} -> {df.event_time.max()}")
    print(f"    symboles  : {', '.join(f'{k}={v:,}' for k, v in df.symbol.value_counts().sort_index().items())}")
    print("    schéma    :")
    print(table.schema)


if __name__ == "__main__":
    main()
