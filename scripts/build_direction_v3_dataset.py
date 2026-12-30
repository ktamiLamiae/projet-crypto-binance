"""Construit le dataset candidat v3 (features v2 + données dérivées Binance).

Toutes les jointures sont orientées vers le passé : pour la ligne t, on
n'utilise que des observations dont l'horodatage de disponibilité est <= t.
Le label reste le label_up_next corrigé de v2 (close(t+5) > close(t)).
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
DERIV = DATA / "binance_derivatives"
OUT = DATA / "direction_v3_features.parquet"
COLS_OUT = DATA / "direction_v3_feature_columns.json"
EPS = 1e-12


def zscore_by_symbol(df: pd.DataFrame, col: str, window: int) -> pd.Series:
    out = pd.Series(index=df.index, dtype="float64")
    for sym, idx in df.groupby("symbol").groups.items():
        s = df.loc[idx, col].astype("float64")
        mean = s.rolling(window, min_periods=window).mean()
        std = s.rolling(window, min_periods=window).std(ddof=0)
        out.loc[idx] = (s - mean) / (std + EPS)
    return out


def pct_change_by_symbol(df: pd.DataFrame, col: str, lag: int) -> pd.Series:
    s = df.groupby("symbol")[col].shift(lag)
    return df[col].astype("float64") / (s.astype("float64") + EPS) - 1.0


def build_metrics_features() -> tuple[pd.DataFrame, list[str]]:
    d = pd.read_parquet(DERIV / "futures_metrics_5m.parquet").sort_values(["symbol", "create_time"]).reset_index(drop=True)
    d["oi_value_log"] = np.log1p(d["sum_open_interest_value"].astype("float64"))
    d["oi_change_5m"] = pct_change_by_symbol(d, "sum_open_interest_value", 1)
    d["oi_change_15m"] = pct_change_by_symbol(d, "sum_open_interest_value", 3)
    d["oi_change_60m"] = pct_change_by_symbol(d, "sum_open_interest_value", 12)
    d["oi_log_z60"] = zscore_by_symbol(d, "oi_value_log", 12)

    ratio_cols = {
        "count_toptrader_long_short_ratio": "top_account_ratio",
        "sum_toptrader_long_short_ratio": "top_position_ratio",
        "count_long_short_ratio": "global_account_ratio",
        "sum_taker_long_short_vol_ratio": "taker_volume_ratio",
    }
    for raw, short in ratio_cols.items():
        d[raw] = d[raw].astype("float64")
        d[f"{short}_chg5"] = pct_change_by_symbol(d, raw, 1)
        d[f"{short}_chg15"] = pct_change_by_symbol(d, raw, 3)
        d[f"{short}_chg60"] = pct_change_by_symbol(d, raw, 12)
        d[f"{short}_z60"] = zscore_by_symbol(d, raw, 12)

    # Croisement prix / open interest : une hausse de l'OI pendant une hausse
    # du prix n'a pas le même sens qu'une hausse de l'OI pendant une baisse.
    cols = [
        "sum_open_interest_value", "oi_value_log", "oi_change_5m", "oi_change_15m",
        "oi_change_60m", "oi_log_z60",
    ]
    for raw, short in ratio_cols.items():
        cols += [raw, f"{short}_chg5", f"{short}_chg15", f"{short}_chg60", f"{short}_z60"]
    return d[["symbol", "create_time", *cols]], cols


def build_premium_features() -> tuple[pd.DataFrame, list[str]]:
    p = pd.read_parquet(DERIV / "premium_index_5m.parquet").sort_values(["symbol", "open_time"]).reset_index(drop=True)
    p["premium_bps"] = p["close"].astype("float64") * 10000.0
    p["premium_chg_5m"] = p.groupby("symbol")["premium_bps"].diff(1)
    p["premium_chg_15m"] = p.groupby("symbol")["premium_bps"].diff(3)
    p["premium_chg_60m"] = p.groupby("symbol")["premium_bps"].diff(12)
    p["premium_z60"] = zscore_by_symbol(p, "premium_bps", 12)
    p["premium_vol60"] = 0.0
    p["premium_ma60"] = 0.0
    for sym, idx in p.groupby("symbol").groups.items():
        s = p.loc[idx, "premium_bps"].astype("float64")
        p.loc[idx, "premium_vol60"] = s.rolling(12, min_periods=12).std(ddof=0)
        p.loc[idx, "premium_ma60"] = s.rolling(12, min_periods=12).mean()
    # Une barre 5 min ouverte à open_time n'est disponible qu'après sa clôture.
    p["available_time"] = p["open_time"] + pd.Timedelta(minutes=5)
    cols = ["premium_bps", "premium_chg_5m", "premium_chg_15m", "premium_chg_60m",
            "premium_z60", "premium_vol60", "premium_ma60"]
    return p[["symbol", "available_time", *cols]], cols


def build_funding_features() -> tuple[pd.DataFrame, list[str]]:
    f = pd.read_parquet(DERIV / "funding_rate.parquet").sort_values(["symbol", "fundingTime"]).reset_index(drop=True)
    f["funding_bps"] = f["fundingRate"].astype("float64") * 10000.0
    f["funding_chg_bps"] = f.groupby("symbol")["funding_bps"].diff(1)
    f["funding_roll24h_bps"] = 0.0
    for sym, idx in f.groupby("symbol").groups.items():
        s = f.loc[idx, "funding_bps"].astype("float64")
        f.loc[idx, "funding_roll24h_bps"] = s.rolling(3, min_periods=3).sum()
    cols = ["funding_bps", "funding_chg_bps", "funding_roll24h_bps"]
    return f[["symbol", "fundingTime", *cols]], cols


def build_book_features() -> tuple[pd.DataFrame, list[str]]:
    b = pd.read_parquet(DERIV / "book_depth_1m_features.parquet").sort_values(["symbol", "window_start"]).reset_index(drop=True)
    bcols = [c for c in b.columns if c.startswith("bd_")]
    return b[["symbol", "window_start", *bcols]], bcols


def merge_asof_past(left: pd.DataFrame, right: pd.DataFrame, left_time: str, right_time: str, cols: list[str]) -> pd.DataFrame:
    left = left.sort_values(left_time).reset_index(drop=True)
    right = right.sort_values(right_time).reset_index(drop=True)
    merged = pd.merge_asof(
        left, right[["symbol", right_time, *cols]],
        left_on=left_time, right_on=right_time, by="symbol",
        direction="backward", allow_exact_matches=True,
    )
    return merged.drop(columns=[right_time])


def main() -> None:
    import pandas as pd
    features = pd.read_parquet(DATA / "features_v2_export.parquet")
    print("v2:", features.shape)
    v2cols = [c for c in features.columns if c not in {
        "symbol", "window_start", "close_price", "target_return_5m", "label_up_next"
    }]
    print("v2 features:", len(v2cols))

    metrics, mcols = build_metrics_features()
    d = merge_asof_past(features, metrics, "window_start", "create_time", mcols)

    premium, pcols = build_premium_features()
    d = merge_asof_past(d, premium, "window_start", "available_time", pcols)

    funding, fcols = build_funding_features()
    d = merge_asof_past(d, funding, "window_start", "fundingTime", fcols)

    book, bcols = build_book_features()
    # jointure exacte minute : le snapshot du carnet de la minute t est connu
    # avant la clôture de la bougie t (utilisée pour la prédiction).
    d = d.merge(book[["symbol", "window_start", *bcols]], on=["symbol", "window_start"], how="left")
    # Incident public Binance Vision bookDepth (issue #496) : les bandes ask
    # internes (+0,2 %, +1 %, +2 %) sont restées figées entre le 03/09/2026
    # vers 12:00 UTC et le 10/09/2026 (récupération constatée le 11/09).
    # On invalide prudemment toute la fenêtre pour tous les symboles.
    bad_book = (d["window_start"] >= "2026-09-03") & (d["window_start"] < "2026-09-11")
    d.loc[bad_book, bcols] = np.nan

    # ---- Contexte cross-asset des données dérivées ----
    # Pour une paire donnée, on expose la moyenne marché et l'écart à cette
    # moyenne. On ajoute aussi trois variables BTC comme référence de marché.
    cross_source = [
        "oi_change_5m", "oi_change_60m", "premium_bps", "premium_chg_5m",
        "sum_taker_long_short_vol_ratio", "count_long_short_ratio", "bd_imbalance_1", "bd_imbalance_5",
    ]
    cross_cols = []
    for col in cross_source:
        market = d.groupby("window_start")[col].transform("mean")
        d[f"market_{col}"] = market
        d[f"rel_{col}"] = d[col] - market
        cross_cols += [f"market_{col}", f"rel_{col}"]
    btc_cols = ["bd_imbalance_1", "oi_change_5m", "premium_bps"]
    btc = d.loc[d["symbol"] == "BTCUSDT", ["window_start", *btc_cols]].rename(
        columns={c: f"btc_{c}" for c in btc_cols}
    )
    d = d.merge(btc, on="window_start", how="left")
    btc_market_cols = [f"btc_{c}" for c in btc_cols]

    # On interdit les lignes dont les nouvelles features sont incomplètes.
    # Les NaN de warm-up v2 existaient déjà et étaient écartés par v2.
    # Les features de carnet peuvent être NaN (journées d'incident Binance) :
    # les modèles à histogrammes les gèrent nativement. On ne supprime que les
    # lignes sans les autres features dérivées disponibles.
    new_cols = mcols + pcols + fcols
    before = len(d)
    d = d.dropna(subset=new_cols).reset_index(drop=True)
    print("lignes après nouvelles features complètes:", len(d), "/", before)
    print("période:", d.window_start.min(), "->", d.window_start.max())
    all_cols = [c for c in d.columns if c not in {"symbol", "window_start", "close_price", "target_return_5m", "label_up_next"}]
    print("total features:", len(all_cols))
    for c in all_cols:
        if d[c].dtype.kind in "fi" and d[c].dtype != "float64":
            d[c] = d[c].astype("float32")
    # conserver le format lisible pour le modèle
    d.to_parquet(OUT, index=False)
    COLS_OUT.write_text(json.dumps({
        "v2": v2cols,
        "derivatives": mcols + pcols + fcols + bcols,
        "cross": cross_cols + btc_market_cols,
        "all": all_cols,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print("écrit", OUT, OUT.stat().st_size / 1e6, "MB")


if __name__ == "__main__":
    main()
