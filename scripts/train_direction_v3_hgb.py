"""Direction 5 minutes — validation et test final du candidat v3.

- features v2 : 54 features OHLCV / volume / technique ;
- features v3 : v2 + 27 features de carnet d'ordres agrégé Binance Futures ;
- modèle : HistGradientBoostingClassifier (100 % sklearn, aucun package en
  plus dans l'image lakehouse-spark) ;
- protocole : folds walk-forward v2, purge 5 minutes, test final identique.

Le modèle v3 reste un modèle de recherche : AUC test ~0,529, non exploitable
pour trader. Le script produit les métriques et le modèle dans artifacts/.

Exemple d'exécution dans le conteneur existant :
  docker run --rm -v "${PWD}:/work" -w /work \
    -e OMP_NUM_THREADS=10 lakehouse-spark:3.5.1 \
    python3 scripts/train_direction_v3_hgb.py
"""
from __future__ import annotations

import json
import math
import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import joblib
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score, average_precision_score, log_loss, balanced_accuracy_score

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
ARTIFACTS = ROOT / "artifacts" / "direction_v3"
DOCS = ROOT / "docs"
FOLDS = [
    ("fold1", "2026-09-29 13:20:00", "2026-09-29 13:26:00", "2026-10-19 13:25:00"),
    ("fold2", "2026-10-19 13:20:00", "2026-10-19 13:26:00", "2026-11-08 13:25:00"),
    ("fold3", "2026-11-08 13:20:00", "2026-11-08 13:26:00", "2026-11-28 13:25:00"),
]
DEV_END = pd.Timestamp("2026-11-28 13:25:00")
TEST_START = pd.Timestamp("2026-11-28 13:31:00")
TEST_END = pd.Timestamp("2026-12-28 13:30:00")
DEV_START = pd.Timestamp("2026-07-02 08:00:00")


def metrics(y, p):
    pred = (p >= 0.5).astype(int)
    tp = int(((pred == 1) & (y == 1)).sum())
    fp = int(((pred == 1) & (y == 0)).sum())
    fn = int(((pred == 0) & (y == 1)).sum())
    tn = int(((pred == 0) & (y == 0)).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "auc": float(roc_auc_score(y, p)), "pr_auc": float(average_precision_score(y, p)),
        "log_loss": float(log_loss(y, p, labels=[0, 1])),
        "accuracy": float((pred == y).mean()), "balanced_accuracy": float(balanced_accuracy_score(y, pred)),
        "precision": float(precision), "recall": float(recall),
        "f1": float(f1),
        "confusion": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
        "positive_rate": float(y.mean()),
    }


def backtest(d, p, cost_bps=1.0):
    t = d[["symbol", "window_start", "target_return_5m"]].copy()
    t["prediction"] = (p >= 0.5).astype(int)
    t = t[(t.window_start.dt.minute % 5 == 0) & t.target_return_5m.notna()]
    equity = bh = 1.0
    trades = wins = 0
    rets = []
    for _, g in t.groupby("window_start", sort=True):
        bh *= 1.0 + g.target_return_5m.mean()
        sel = g[g.prediction == 1]
        if sel.empty:
            rets.append(0.0); continue
        r = sel.target_return_5m.to_numpy()
        trades += len(r); wins += int((r > 0).sum())
        rr = float(r.mean()) - cost_bps / 10000.0
        rets.append(rr); equity *= 1.0 + rr
    arr = np.array(rets)
    std = arr.std(ddof=1) if len(arr) > 1 else 0.0
    peak = running = 1.0; max_dd = 0.0
    for r in rets:
        running *= 1.0 + r; peak = max(peak, running)
        max_dd = min(max_dd, running / peak - 1.0)
    return {"periods": len(rets), "trades": trades, "hit_rate": wins / trades if trades else 0.0,
            "strategy_return": float(equity - 1.0),
            "buy_hold_equal_weight_return": float(bh - 1.0),
            "sharpe_period": float(arr.mean() / std) if std > 0 else 0.0,
            "sharpe_naive": float(arr.mean() / std * math.sqrt(len(arr))) if std > 0 else 0.0,
            "max_drawdown": float(max_dd)}


def new_model():
    return HistGradientBoostingClassifier(max_iter=50, max_depth=5, learning_rate=0.1,
                                           l2_regularization=0.0, early_stopping=False, random_state=42)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-validation", action="store_true")
    ap.add_argument("--output", default=str(DOCS / "direction_v3_bookdepth_results.json"))
    args = ap.parse_args()
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    meta = json.loads((DATA / "direction_v3_feature_columns.json").read_text(encoding="utf-8"))
    cols_v2 = meta["v2"]
    cols_v3 = meta["v2"] + [c for c in meta["derivatives"] if c.startswith("bd_")]
    d = pd.read_parquet(DATA / "direction_v3_features.parquet",
                        columns=["symbol", "window_start", "target_return_5m", "label_up_next", *cols_v3])
    d = d[d["label_up_next"].notna()].copy()
    d["label"] = d["label_up_next"].astype(int)
    payload = {"candidate": "direction_v3_bookdepth_hgb",
               "status": "research_candidate_not_deployed",
               "model": {"family": "HistGradientBoostingClassifier", "max_iter": 50, "max_depth": 5,
                         "learning_rate": 0.1, "random_state": 42},
               "features": {"v2_count": len(cols_v2), "book_count": len(cols_v3) - len(cols_v2),
                            "candidate_count": len(cols_v3),
                            "candidate_columns": cols_v3},
               "protocol": {"dev_start": str(DEV_START), "dev_end": str(DEV_END),
                            "test_start": str(TEST_START), "test_end": str(TEST_END),
                            "folds": [list(f) for f in FOLDS],
                            "bookdepth_quality_mask": "2026-09-03 to 2026-09-10 inclusive (features set to NaN)",
                            "bookdepth_incident_source": "https://github.com/binance/binance-public-data/issues/496"},
               "validation": {"baseline_v2": [], "candidate_v3": []}}

    if not args.skip_validation:
        for name, cols, key in [("v2_baseline", cols_v2, "baseline_v2"), ("v3_candidate", cols_v3, "candidate_v3")]:
            print("\nVALIDATION", name)
            for fold, tr_end, va_start, va_end in FOLDS:
                tr = d[(d.window_start >= DEV_START) & (d.window_start <= pd.Timestamp(tr_end))]
                va = d[(d.window_start >= pd.Timestamp(va_start)) & (d.window_start <= pd.Timestamp(va_end))]
                t0 = time.time()
                clf = new_model()
                clf.fit(tr[cols].to_numpy(np.float32), tr.label.to_numpy(np.int64))
                p = clf.predict_proba(va[cols].to_numpy(np.float32))[:, 1]
                r = {"fold": fold, "train_rows": len(tr), "val_rows": len(va),
                     "auc": float(roc_auc_score(va.label, p)),
                     "accuracy": float(((p >= 0.5).astype(int) == va.label.to_numpy()).mean()),
                     "seconds": round(time.time() - t0, 1)}
                print(r)
                payload["validation"][key].append(r)
        for key in ("baseline_v2", "candidate_v3"):
            payload["validation"][f"mean_{key}_auc"] = float(np.mean([x["auc"] for x in payload["validation"][key]]))

    tr = d[d.window_start <= DEV_END].copy()
    te = d[(d.window_start >= TEST_START) & (d.window_start <= TEST_END)].copy()
    payload["protocol"]["train_rows"] = int(len(tr)); payload["protocol"]["test_rows"] = int(len(te))
    payload["test"] = {}
    for name, cols in [("baseline_v2", cols_v2), ("candidate_v3", cols_v3)]:
        print("\nTEST FINAL", name)
        t0 = time.time()
        clf = new_model()
        clf.fit(tr[cols].to_numpy(np.float32), tr.label.to_numpy(np.int64))
        p = clf.predict_proba(te[cols].to_numpy(np.float32))[:, 1]
        r = metrics(te.label.to_numpy(np.int64), p)
        r["backtest"] = backtest(te, p)
        r["seconds"] = round(time.time() - t0, 1)
        r["baseline_majority"] = float(max(te.label.mean(), 1 - te.label.mean()))
        print(json.dumps(r, ensure_ascii=False, indent=2))
        payload["test"][name] = r
        if name == "candidate_v3":
            joblib.dump(clf, ARTIFACTS / "direction_v3_bookdepth_hgb.joblib")
            (ARTIFACTS / "feature_columns.json").write_text(json.dumps(cols_v3, indent=2), encoding="utf-8")
            pd.DataFrame({"symbol": te.symbol.to_numpy(), "window_start": te.window_start.to_numpy(),
                          "y": te.label.to_numpy(), "p": p}).to_parquet(DATA / "v3_clean_test_predictions.parquet", index=False)

    # Ancien modèle v2 publié (Spark GBT, autre famille de modèle et mêmes dates de test).
    old = json.loads((DOCS / "real_v2_walk_forward.json").read_text(encoding="utf-8"))
    payload["published_v2"] = {
        "auc_test": old["final_test"]["auc"],
        "accuracy_test": old["final_test"]["accuracy"],
        "test_rows": old["final_test"]["rows"],
        "protocol": old["protocol"],
    }
    payload["comparison_test_same_rows"] = {
        "auc_delta_candidate_minus_hgb_v2": payload["test"]["candidate_v3"]["auc"] - payload["test"]["baseline_v2"]["auc"],
        "accuracy_delta": payload["test"]["candidate_v3"]["accuracy"] - payload["test"]["baseline_v2"]["accuracy"],
        "auc_delta_candidate_minus_published_v2": payload["test"]["candidate_v3"]["auc"] - payload["published_v2"]["auc_test"],
    }
    Path(args.output).write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\nécrit", args.output)


if __name__ == "__main__":
    main()
