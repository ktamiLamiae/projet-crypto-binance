"""Generate small, deterministic Parquet datasets for parallel development."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path
import random

import pyarrow as pa
import pyarrow.parquet as pq


def generate(output_dir: Path, seed: int = 42) -> None:
    """Write sample silver trades and hourly gold metrics into output_dir."""
    rng = random.Random(seed)
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)

    trade_count = 100
    base_price = 65_000.0
    timestamps = [
        now - timedelta(minutes=trade_count - index)
        for index in range(trade_count)
    ]
    prices = [
        round(base_price + rng.uniform(-500, 500), 2)
        for _ in range(trade_count)
    ]
    quantities = [round(rng.uniform(0.001, 0.25), 6) for _ in range(trade_count)]

    silver = pa.table(
        {
            "trade_id": list(range(1, trade_count + 1)),
            "symbol": ["BTCUSDT"] * trade_count,
            "trade_time": pa.array(timestamps, type=pa.timestamp("us", tz="UTC")),
            "price": prices,
            "quantity": quantities,
            "is_buyer_maker": [bool(rng.getrandbits(1)) for _ in range(trade_count)],
        }
    )

    hourly_timestamps = [now - timedelta(hours=offset) for offset in range(23, -1, -1)]
    gold = pa.table(
        {
            "window_start": pa.array(
                hourly_timestamps, type=pa.timestamp("us", tz="UTC")
            ),
            "symbol": ["BTCUSDT"] * len(hourly_timestamps),
            "trade_count": [rng.randint(80, 250) for _ in hourly_timestamps],
            "volume": [round(rng.uniform(1.0, 20.0), 6) for _ in hourly_timestamps],
            "vwap": [
                round(base_price + rng.uniform(-500, 500), 2)
                for _ in hourly_timestamps
            ],
        }
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(silver, output_dir / "silver_trades.parquet")
    pq.write_table(gold, output_dir / "gold_metrics.parquet")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Directory where the Parquet files will be written.",
    )
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate(args.output_dir, args.seed)


if __name__ == "__main__":
    main()
