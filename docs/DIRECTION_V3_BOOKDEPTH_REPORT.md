# Direction à 5 minutes — modèle v3 avec données dérivées et carnet d’ordres

**Date :** 28 décembre 2026  
**Statut :** candidat de recherche, **non déployé**  
**Verdict :** le modèle v3 bat le modèle v2 **très légèrement** en AUC, mais reste
**non exploitable pour trader**. Le gain est réel sur le test final, mais trop
faible pour changer la conclusion.

---

## 1. Réponse courte

Oui, on peut faire un peu mieux que l’AUC test **0,5237** du modèle v2 publié :

| Modèle | AUC validation (3 folds) | AUC test final | Accuracy test |
|---|---:|---:|---:|
| v2 publié — Spark GBT, 54 features | 0,5238 | 0,52371 | 51,73 % |
| Baseline HGB, 54 features v2 | 0,52655 | 0,52845 | 52,30 % |
| **Candidat v3 — HGB, 54 features + 27 features de carnet** | **0,52799** | **0,52942** | **52,37 %** |

**Lecture importante :**

- face au modèle v2 publié (Spark GBT), le candidat gagne **+0,00571 d’AUC** ;
- mais une grande partie de cet écart vient du **changement de famille de
  modèle** (HistGradientBoosting au lieu de Spark GBT) ;
- à modèle et lignes comparables, les 27 features de carnet n’apportent que
  **+0,00096 d’AUC test** et **+0,00144 d’AUC validation** ;
- l’accuracy passe de 52,30 % à 52,37 % face à la baseline HGB, le F1 baisse
  (0,4402 contre 0,4470) et le backtest reste très négatif : **−44,20 %**,
  contre −14,06 % pour le buy & hold.

> Conclusion : nous avons bien amélioré le modèle v2 d’une petite quantité,
> mais **le modèle de direction à 5 minutes reste proche du hasard et n’est pas
> un modèle de trading**. Le modèle de risque de volatilité reste le modèle
> réellement utile du projet.

---

## 2. Ce qui a été ajouté par rapport à v2

### 2.1. Données dérivées Binance Futures

Téléchargées sur 180 jours, 4 paires, de `2026-07-01` à `2026-12-28` :

- **métriques futures 5 min Binance Vision** : 207 360 lignes ;
  - open interest (quantité et notional),
  - ratio top traders comptes,
  - ratio top traders positions,
  - ratio long/short global,
  - ratio volume taker long/short ;
- **premium index 5 min** : 207 360 lignes ;
- **funding rates** : 2 160 lignes (540 par paire).

### 2.2. Carnet d’ordres agrégé Binance Futures (`bookDepth`)

- 720 fichiers daily (4 symboles × 180 jours), 1 024 928 minutes agrégées après
  déduplication ;
- 12 bandes : ±0,2 %, ±1 %, ±2 %, ±3 %, ±4 %, ±5 % ;
- 27 features construites :
  - déséquilibres bid/ask à ±0,2 %, ±1 %, ±5 % (quantité et notional) ;
  - profondeur totale, log-profondeur, ratio ±0,2 % / ±5 % ;
  - concentration bid/ask près du mid ;
  - pente de déséquilibre ;
  - moyennes 5/15 min, différence 5 min et z-score 60 min ;
- une feature de carnet à la minute t n’est utilisée que pour prédire la bougie
  t+5 ; le snapshot est pris avant la clôture de t.

### 2.3. Nouvelles features v3

Le candidat utilise **81 features** :

- les **54 features v2** (prix, volume, volatilité, RSI, MACD, cross-asset) ;
- les **27 features de carnet d’ordres**.

Les features de funding, premium et ratios long/short ont été testées mais
n’améliorent pas la validation de façon stable ; elles ne sont pas dans le
modèle final.

---

## 3. Protocole et absence de fuite

Le protocole est identique à celui du v2 :

- 180 jours de klines réelles, 4 paires ;
- 3 folds walk-forward de validation de 20 jours ;
- purge de 5 minutes avant la validation ;
- test final de 30 jours **jamais utilisé pour les choix** :
  `2026-11-28 13:31` → `2026-12-28 13:30` UTC ;
- 172 800 lignes de test, 4 paires ;
- features dérivées jointes en **merge_asof backward** : pour la ligne t, seule
  une observation dont l’heure de disponibilité est ≤ t est utilisée ;
- les dynamiques sont recalculées sur la timeline complète, pas jour par jour ;
- le label reste `label_up_next = 1 si close(t+5) > close(t)`.

### Incident de qualité Binance Vision à connaître

Le 27/12, l’archive Binance Vision `bookDepth` a été contrôlée. Un incident
public documenté ([issue #496](https://github.com/binance/binance-public-data/issues/496))
signale que les bandes ask internes (+0,2 %, +1 %, +2 %) sont restées figées
du **3 septembre 2026** jusqu’au **10 septembre 2026**. Nous avons vérifié le
phénomène sur nos fichiers (diversité des prix implicites par bande) et
**invalidé prudemment toutes les features de carnet du 03/09 au 10/09 inclus**
(passage à NaN, géré par le HGB).

D’autres journées sont incomplètes ou absentes dans l’archive
(`2026-07-08`, `2026-07-21`, `2026-10-07`, `2026-10-08`, `2026-10-09`,
`2026-12-15`). Les features de carnet manquantes restent NaN et ne sont pas
imputées à partir du futur. Le reste des features v2 est conservé.

**Sans cette correction, le gain observé était surestimé.**

---

## 4. Résultats détaillés

### 4.1. Validation walk-forward

| Fold | v2 — HGB, 54 features | v3 — HGB, 81 features | Gain |
|---|---:|---:|---:|
| fold1 | 0,521933 | 0,523089 | +0,001156 |
| fold2 | 0,527743 | 0,530317 | +0,002574 |
| fold3 | 0,529973 | 0,530577 | +0,000604 |
| **Moyenne** | **0,526550** | **0,527994** | **+0,001444** |

Le candidat gagne sur les 3 folds, avec un gain très petit.

### 4.2. Test final — 172 800 lignes

| Métrique | Baseline HGB v2 | Candidat v3 |
|---|---:|---:|
| ROC AUC | 0,528455 | **0,529419** |
| PR AUC | 0,508982 | 0,508654 |
| Accuracy | 0,522998 | **0,523744** |
| Balanced accuracy | 0,519213 | 0,519592 |
| Précision | 0,509772 | **0,511104** |
| Rappel | 0,397955 | 0,386581 |
| F1 | 0,446976 | 0,440206 |
| Log loss | 0,691792 | 0,691622 |
| Baseline majoritaire | 0,515608 | 0,515608 |
| Matrice TP / FP / FN / TN | 33 310 / 32 033 / 50 393 / 57 064 | 32 358 / 30 952 / 51 345 / 58 145 |
| Backtest long-only, 1 bp / période | −46,73 % | −44,20 % |
| Buy & hold égal-pondéré | −14,06 % | −14,06 % |
| Signaux / trades | 13 112 | 12 762 |
| Hit rate | 50,21 % | 50,52 % |
| Max drawdown | −47,08 % | −44,59 % |

Le test final confirme une hausse **microscopique** de l’AUC (+0,00096) et de
l’accuracy (+0,00075) face à la même baseline HGB. En revanche, le rappel et le
F1 baissent, et le backtest reste largement négatif.

---

## 5. Ce qui a été exploré sans succès convaincant

- Modèle LightGBM avec features v2 + carnet : résultats proches du HGB, sans
  gain décisif après correction des données.
- Features dérivées seules (open interest, ratios long/short, funding, premium) :
  pas d’amélioration stable.
- Cible cross-sectionnelle « le symbole fait-il mieux que la moyenne des
  4 paires ? » : AUC validation ~0,529, sans gain décisif.
- Horizons plus courts : à 1 minute, l’AUC de validation remonte autour de
  **0,54** (contre ~0,52–0,53 à 5 minutes), mais le taux de rotation et les
  coûts de transaction rendent l’exploitation très improbable. Ce n’est plus
  la cible 5 minutes du modèle initial.
- Tuning HGB : les petites variations de profondeur/itérations/learning rate
  donnent des écarts inférieurs à 0,0003 d’AUC, donc non significatifs.

---

## 6. Limites et décision

- **Gain trop faible pour être utile économiquement** : AUC test 0,5294 ; au
  mieux le modèle est très légèrement au-dessus du hasard.
- Backtest négatif, même avec des coûts très optimistes de 1 bp par période.
- Les features de carnet sont issues de **futures** ; le prix prédit est le
  spot. Ce n’est pas un carnet spot.
- L’archive `bookDepth` a eu un incident de qualité ; la fenêtre affectée a été
  exclue, mais il faudrait une surveillance automatisée.
- Le modèle n’est pas calibré, pas surveillé et **pas déployé** dans Airflow,
  MLflow ou Superset. C’est un résultat de recherche reproductible.
- Le modèle de risque de volatilité (`risk_gbt_vol15_v1`, AUC 0,8611) reste
  le seul modèle réellement utile du projet.

---

## 7. Fichiers et reproduction

### Scripts ajoutés

- [scripts/fetch_binance_derivatives.py](../scripts/fetch_binance_derivatives.py)
- [scripts/fetch_binance_bookdepth.py](../scripts/fetch_binance_bookdepth.py)
- [scripts/build_direction_v3_dataset.py](../scripts/build_direction_v3_dataset.py)
- [scripts/train_direction_v3_hgb.py](../scripts/train_direction_v3_hgb.py)
- [scripts/export_v2_features_for_v3.py](../scripts/export_v2_features_for_v3.py)

### Artefacts

- Modèle : [artifacts/direction_v3/direction_v3_bookdepth_hgb.joblib](../artifacts/direction_v3/direction_v3_bookdepth_hgb.joblib)
- Features du modèle : [artifacts/direction_v3/feature_columns.json](../artifacts/direction_v3/feature_columns.json)
- Métriques consolidées : [docs/direction_v3_bookdepth_results.json](direction_v3_bookdepth_results.json)
- Métriques du test final seules : [docs/direction_v3_bookdepth_test_metrics.json](direction_v3_bookdepth_test_metrics.json)

### Commandes (dans le conteneur `lakehouse-spark:3.5.1`)

```bash
# 1. Télécharger les données dérivées et le carnet
python3 scripts/fetch_binance_derivatives.py \
  --start "2026-07-01 13:36:00" --end "2026-12-28 13:35:00"
python3 scripts/fetch_binance_bookdepth.py \
  --start-date 2026-07-01 --end-date 2026-12-27

# 2. Exporter les features v2 depuis Delta si nécessaire
#    (scripts/export_v2_features_for_v3.py, via spark-submit et MinIO)

# 3. Construire le dataset v3
python3 scripts/build_direction_v3_dataset.py

# 4. Rejouer la validation et le test final
python3 scripts/train_direction_v3_hgb.py
```

Le dataset v3 (`data/direction_v3_features.parquet`, 740 Mo) reste local et
ignoré par Git ; les scripts et le modèle final sont versionnés.
