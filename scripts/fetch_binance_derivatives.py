"""Télécharge les données dérivées Binance UTC pour le modèle de direction v3.

Trois sources publiques :
  - snapshots 5 min des métriques futures Binance Vision (open interest,
    ratios long/short, taker long/short) ;
  - klines 5 min du premium index (base perpétuelle/spot) via l'API futures ;
  - historique des funding rates via l'API futures.

Les dates sont volontairement explicites pour rester reproductibles.
Exemple :
  python scripts/fetch_binance_derivatives.py \
      --start "2026-07-01 13:36:00" --end "2026-12-28 13:35:00" \
      --output-dir data/binance_derivatives
"""
from __future__ import annotations

import argparse
import io
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

DEFAULT_SYMBOLS = "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT"
VISION = "https://data.binance.vision/data/futures/um/daily/metrics"
FAPI = "https://fapi.binance.com"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Télécharger les données dérivées Binance")
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    parser.add_argument("--start", default="2026-07-01 13:36:00", help="Début UTC ISO")
    parser.add_argument("--end", default="2026-12-28 13:35:00", help="Fin UTC ISO")
    parser.add_argument("--output-dir", default="data/binance_derivatives")
    return parser.parse_args()


def utc(s: str) -> pd.Timestamp:
    return pd.Timestamp(s, tz="UTC")


def fetch_metrics_one(symbol: str, day: date, session: requests.Session) -> pd.DataFrame:
    url = f"{VISION}/{symbol}/{symbol}-metrics-{day.isoformat()}.zip"
    for attempt in range(5):
        r = session.get(url, timeout=45)
        if r.status_code == 404:
            return pd.DataFrame()
        if r.status_code == 429:
            time.sleep(int(r.headers.get("Retry-After", "10")))
            continue
        try:
            r.raise_for_status()
            with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
                name = next(n for n in zf.namelist() if n.endswith(".csv"))
                with zf.open(name) as fh:
                    return pd.read_csv(fh)
        except Exception:
            if attempt == 4:
                raise
            time.sleep(2 ** attempt)
    return pd.DataFrame()


def download_metrics(symbols: list[str], start: date, end: date, out_dir: Path) -> pd.DataFrame:
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    frames = []
    missing = []
    with ThreadPoolExecutor(max_workers=16) as ex:
        futures = {}
        for sym in symbols:
            for day in days:
                sess = requests.Session()
                sess.headers.update({"User-Agent": "projet-bigdata-binance-v3/1.0"})
                futures[ex.submit(fetch_metrics_one, sym, day, sess)] = (sym, day)
        for i, fut in enumerate(as_completed(futures), 1):
            sym, day = futures[fut]
            try:
                df = fut.result()
            except Exception as exc:
                print(f"ERREUR {sym} {day}: {exc}")
                missing.append((sym, day))
                continue
            if df.empty:
                missing.append((sym, day))
                continue
            df["symbol"] = sym
            df["source_date"] = day.isoformat()
            frames.append(df)
            if i % 100 == 0:
                print(f"  metrics: {i}/{len(futures)} fichiers")
    out = pd.concat(frames, ignore_index=True)
    out["create_time"] = pd.to_datetime(out["create_time"], utc=True).dt.tz_convert("UTC").dt.tz_localize(None)
    out = out.drop_duplicates(["symbol", "create_time"]).sort_values(["symbol", "create_time"])
    print(f"Métriques futures : {len(out):,} lignes | {out['symbol'].nunique()} symboles | "
          f"{out['create_time'].min()} -> {out['create_time'].max()}")
    if missing:
        print(f"Dates manquantes : {len(missing)} (voir liste ci-dessous)")
        for m in missing[:20]:
            print("  ", m)
    out.to_parquet(out_dir / "futures_metrics_5m.parquet", index=False)
    return out


def fetch_api_series(symbol: str, endpoint: str, params: dict, start_ms: int, end_ms: int, session: requests.Session):
    rows = []
    cursor = start_ms
    while cursor <= end_ms:
        p = {**params, "symbol": symbol, "startTime": cursor, "endTime": end_ms,
             "limit": 1000 if endpoint.endswith("fundingRate") else 1500}
        for attempt in range(6):
            r = session.get(FAPI + endpoint, params=p, timeout=45)
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", "10")))
                continue
            r.raise_for_status()
            data = r.json()
            break
        else:
            raise RuntimeError(f"Échec {endpoint} {symbol}")
        if not data:
            break
        rows.extend(data)
        if endpoint.endswith("fundingRate"):
            # fundingRate n'a pas de pagination nécessaire avec startTime,
            # mais on garde cette branche pour le rendu générique.
            break
        next_cursor = int(data[-1][0]) + (5 * 60 * 1000)
        if next_cursor <= cursor:
            break
        cursor = next_cursor
        time.sleep(0.08)
    return rows


def main() -> None:
    args = parse_args()
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    start_dt = utc(args.start)
    end_dt = utc(args.end)
    start_ms = int(start_dt.value // 1_000_000)
    end_ms = int(end_dt.value // 1_000_000)
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    # Les fichiers daily metrics ne sont pas encore publiés pour le jour courant.
    last_metrics_day = (end_dt - pd.Timedelta(days=1)).date()
    metrics = download_metrics(symbols, start_dt.date(), last_metrics_day, out_dir)

    session = requests.Session()
    session.headers.update({"User-Agent": "projet-bigdata-binance-v3/1.0"})

    # ---- Premium index 5 min ----
    frames = []
    for sym in symbols:
        rows = fetch_api_series(sym, "/fapi/v1/premiumIndexKlines", {"interval": "5m"}, start_ms, end_ms, session)
        cols = ["open_time", "open", "high", "low", "close", "volume", "close_time",
                "quote_volume", "count", "taker_buy_base_volume", "taker_buy_quote_volume", "ignore"]
        frame = pd.DataFrame(rows, columns=cols)
        frame["symbol"] = sym
        frame["open_time"] = pd.to_datetime(frame["open_time"], unit="ms", utc=True).dt.tz_localize(None)
        frame["close_time"] = pd.to_datetime(frame["close_time"], unit="ms", utc=True).dt.tz_localize(None)
        for c in ["open", "high", "low", "close", "volume", "quote_volume"]:
            frame[c] = pd.to_numeric(frame[c], errors="coerce")
        frame["count"] = pd.to_numeric(frame["count"], errors="coerce")
        frames.append(frame)
        print(f"premium {sym}: {len(frame):,} lignes")
    prem = pd.concat(frames, ignore_index=True).sort_values(["symbol", "open_time"])
    prem.to_parquet(out_dir / "premium_index_5m.parquet", index=False)

    # ---- Funding rates ----
    frames = []
    for sym in symbols:
        rows = fetch_api_series(sym, "/fapi/v1/fundingRate", {}, start_ms, end_ms, session)
        frame = pd.DataFrame(rows)
        frame["symbol"] = sym
        frame["fundingTime"] = pd.to_datetime(frame["fundingTime"], unit="ms", utc=True).dt.tz_localize(None)
        for c in ["fundingRate", "markPrice"]:
            if c in frame:
                frame[c] = pd.to_numeric(frame[c], errors="coerce")
        frames.append(frame)
        print(f"funding {sym}: {len(frame):,} lignes")
    funding = pd.concat(frames, ignore_index=True).sort_values(["symbol", "fundingTime"])
    funding.to_parquet(out_dir / "funding_rate.parquet", index=False)

    print("Terminé :", out_dir.resolve())


if __name__ == "__main__":
    main()
