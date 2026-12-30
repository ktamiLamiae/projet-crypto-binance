"""Télécharge et agrège le carnet d'ordres agrégé Binance Futures (bookDepth) en
features minute pour le modèle de direction v3.

Binance Vision publie un snapshot toutes les ~30 secondes avec la profondeur
cumulée (quantity et notional) à ±0.2 %, ±1 %, ±2 %, ±3 %, ±4 %, ±5 %.
Pour chaque minute, on prend le dernier snapshot de la minute (disponible avant
la clôture de la bougie) puis on calcule des déséquilibres bid/ask, la
concentration près du mid et leur dynamique sur 5/15/60 minutes.

Exemple :
  python scripts/fetch_binance_bookdepth.py \
      --start-date 2026-07-01 --end-date 2026-12-27
"""
from __future__ import annotations

import argparse
import io
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import requests

DEFAULT_SYMBOLS = "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT"
VISION = "https://data.binance.vision/data/futures/um/daily/bookDepth"
LEVEL_MAP = {
    -5.0: "bid_5", -4.0: "bid_4", -3.0: "bid_3", -2.0: "bid_2", -1.0: "bid_1", -0.2: "bid_02",
    0.2: "ask_02", 1.0: "ask_1", 2.0: "ask_2", 3.0: "ask_3", 4.0: "ask_4", 5.0: "ask_5",
}
EPS = 1e-12


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Télécharger et agréger bookDepth Binance")
    p.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    p.add_argument("--start-date", default="2026-07-01")
    p.add_argument("--end-date", default="2026-12-27")
    p.add_argument("--raw-dir", default="data/binance_bookdepth/raw")
    p.add_argument("--output", default="data/binance_derivatives/book_depth_1m_features.parquet")
    p.add_argument("--workers", type=int, default=16)
    return p.parse_args()


def dates_between(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def download_file(symbol: str, day: date, raw_dir: Path) -> Path:
    sym_dir = raw_dir / symbol
    sym_dir.mkdir(parents=True, exist_ok=True)
    out = sym_dir / f"{symbol}-bookDepth-{day.isoformat()}.zip"
    if out.exists() and out.stat().st_size > 0:
        return out
    url = f"{VISION}/{symbol}/{symbol}-bookDepth-{day.isoformat()}.zip"
    session = requests.Session()
    session.headers.update({"User-Agent": "projet-bigdata-binance-v3/1.0"})
    for attempt in range(5):
        r = session.get(url, timeout=60)
        if r.status_code == 200:
            out.write_bytes(r.content)
            return out
        if r.status_code == 404:
            print(f"absent: {symbol} {day}")
            return out
        if r.status_code == 429:
            time.sleep(int(r.headers.get("Retry-After", "10")))
            continue
        time.sleep(2 ** attempt)
    raise RuntimeError(f"Téléchargement impossible: {symbol} {day} status={r.status_code}")


def process_file(zip_path: Path, symbol: str) -> pd.DataFrame:
    with zipfile.ZipFile(zip_path) as zf:
        csv_name = next(n for n in zf.namelist() if n.endswith(".csv"))
        with zf.open(csv_name) as fh:
            raw = pd.read_csv(fh, usecols=["timestamp", "percentage", "depth", "notional"])
    raw["timestamp"] = pd.to_datetime(raw["timestamp"])
    raw["minute"] = raw["timestamp"].dt.floor("min")
    raw["percentage"] = raw["percentage"].astype(float)
    # dernier snapshot de chaque minute (le snapshot de :30 est connu avant t+1)
    last_mask = raw.groupby("minute")["timestamp"].transform("max") == raw["timestamp"]
    snap = raw.loc[last_mask].copy()
    pv_depth = snap.pivot(index="minute", columns="percentage", values="depth")
    pv_notional = snap.pivot(index="minute", columns="percentage", values="notional")
    out = pd.DataFrame(index=pv_depth.index)
    out.index.name = "window_start"
    for level, name in LEVEL_MAP.items():
        out[name] = pv_depth[level].astype(float)
        out[f"{name}_notional"] = pv_notional[level].astype(float)

    for lvl in ("02", "1", "5"):
        bid = out[f"bid_{lvl}"]
        ask = out[f"ask_{lvl}"]
        out[f"bd_imbalance_{lvl}"] = (bid - ask) / (bid + ask + EPS)
        out[f"bd_notional_imbalance_{lvl}"] = (
            out[f"bid_{lvl}_notional"] - out[f"ask_{lvl}_notional"]
        ) / (out[f"bid_{lvl}_notional"] + out[f"ask_{lvl}_notional"] + EPS)

    out["bd_total_depth_02"] = out["bid_02"] + out["ask_02"]
    out["bd_total_depth_5"] = out["bid_5"] + out["ask_5"]
    out["bd_depth_log_02"] = np.log1p(out["bd_total_depth_02"])
    out["bd_depth_log_5"] = np.log1p(out["bd_total_depth_5"])
    out["bd_depth_ratio_02_5"] = out["bd_total_depth_02"] / (out["bd_total_depth_5"] + EPS)
    out["bd_concentration_bid_02_5"] = out["bid_02"] / (out["bid_5"] + EPS)
    out["bd_concentration_ask_02_5"] = out["ask_02"] / (out["ask_5"] + EPS)
    out["bd_depth_imbalance_slope"] = out["bd_imbalance_02"] - out["bd_imbalance_5"]

    feature_cols = [c for c in out.columns if c.startswith("bd_")]
    out = out[feature_cols].reset_index()
    out.insert(0, "symbol", symbol)
    return out


def add_rolling_features(df: pd.DataFrame) -> pd.DataFrame:
    """Recalcule les dynamiques sur la timeline complète, pas jour par jour.

    Un fichier daily repart à minuit : si on calcule le rolling dans
    process_file, les 60 premières minutes de chaque journée sont perdues.
    On réindexe donc chaque symbole sur une grille minute complète, ce qui
    rend aussi les trous (par ex. 2026-10-08) explicites en NaN.
    """
    pieces = []
    for sym, g in df.groupby("symbol"):
        g = g.sort_values("window_start").set_index("window_start")
        full_index = pd.date_range(g.index.min(), g.index.max(), freq="min")
        s = g.reindex(full_index)
        for lvl in ("02", "1", "5"):
            col = f"bd_imbalance_{lvl}"
            s[f"{col}_ma5"] = s[col].rolling("5min", min_periods=5).mean()
            s[f"{col}_ma15"] = s[col].rolling("15min", min_periods=15).mean()
            s[f"{col}_diff5"] = s[col] - s[col].shift(5)
            mean60 = s[col].rolling("60min", min_periods=60).mean()
            std60 = s[col].rolling("60min", min_periods=60).std(ddof=0)
            s[f"{col}_z60"] = (s[col] - mean60) / (std60 + EPS)
        s["bd_depth_log_02_z60"] = (
            s["bd_depth_log_02"] - s["bd_depth_log_02"].rolling("60min", min_periods=60).mean()
        ) / (s["bd_depth_log_02"].rolling("60min", min_periods=60).std(ddof=0) + EPS)
        s = s.reindex(g.index)
        s["symbol"] = sym
        pieces.append(s.reset_index())
    return pd.concat(pieces, ignore_index=True).sort_values(["symbol", "window_start"])


def main() -> None:
    args = parse_args()
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    raw_dir = Path(args.raw_dir)
    days = dates_between(date.fromisoformat(args.start_date), date.fromisoformat(args.end_date))
    pairs = [(s, d) for s in symbols for d in days]
    print(f"{len(pairs)} fichiers bookDepth à télécharger / vérifier")
    paths = {}
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(download_file, s, d, raw_dir): (s, d) for s, d in pairs}
        for i, fut in enumerate(as_completed(futs), 1):
            s, d = futs[fut]
            paths[(s, d)] = fut.result()
            if i % 100 == 0:
                print(f"  téléchargés/vérifiés: {i}/{len(futs)}")

    frames = []
    for i, (s, d) in enumerate(pairs, 1):
        p = paths[(s, d)]
        if not p.exists() or p.stat().st_size == 0:
            print("skip absent", p)
            continue
        frames.append(process_file(p, s))
        if i % 100 == 0:
            print(f"  agrégés: {i}/{len(pairs)}")
    df = pd.concat(frames, ignore_index=True).sort_values(["symbol", "window_start"])
    df = add_rolling_features(df)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out, index=False)
    print(f"Écrit {out} : {df.shape[0]:,} lignes, {df.shape[1]} colonnes")
    print(df.groupby("symbol").agg(n=("window_start", "size"), debut=("window_start", "min"), fin=("window_start", "max")).to_string())


if __name__ == "__main__":
    main()
