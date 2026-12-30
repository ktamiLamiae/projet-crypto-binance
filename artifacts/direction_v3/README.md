# Direction v3 — modèle de recherche (non déployé)

Ce dossier contient le candidat **direction_v3_bookdepth_hgb** :

- `direction_v3_bookdepth_hgb.joblib` : `HistGradientBoostingClassifier`
  entraîné sur 81 features (54 v2 + 27 carnet d’ordres Binance Futures) ;
- `feature_columns.json` : ordre exact des 81 colonnes d’entrée à fournir au
  modèle.

**Ce modèle n’est pas un modèle de trading.** Sur le test final de 30 jours
(172 800 lignes), il obtient AUC 0,52942, accuracy 52,37 %, mais un backtest
long-only à 1 bp par période de −44,20 %. Le gain par rapport à la même
baseline HGB (54 features) est de +0,00096 d’AUC seulement.

Les features de carnet des 03–10/09/2026 sont invalides et doivent rester NaN
(sources voir `docs/DIRECTION_V3_BOOKDEPTH_REPORT.md`). Le HGB gère les NaN.
Le pipeline v2 n’est pas modifié et le modèle n’est pas enregistré dans MLflow.
