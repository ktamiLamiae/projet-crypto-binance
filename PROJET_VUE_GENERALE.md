# Le projet expliqué simplement

**Projet** : plateforme Big Data Lakehouse pour analyser et prédire les marchés de cryptomonnaies  
**Source** : Binance WebSocket en temps réel + archives historiques Binance  
**Architecture** : Kappa (tout passe par le streaming, avec possibilité de rejouer) + Médaillon (Bronze, Silver, Gold)  
**Paires suivies** : BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT  
**Horizon de prédiction** : environ 5 minutes

> Ce document explique le projet **dans son ensemble**. Il décrit la cible complète,
> pas seulement ce qui est déjà codé. L'état exact d'avancement est précisé au fur et à
> mesure et récapitulé à la fin. Les détails techniques sont dans
> [PROJET_EXPLICATION_DETAILLEE.md](PROJET_EXPLICATION_DETAILLEE.md), et l'historique
> de ce qui a été fait est dans [RETOUR_EXPERIENCE.md](RETOUR_EXPERIENCE.md).

---

## 1. En une phrase

On veut savoir, à partir de données de marché Binance qui arrivent en continu, **où va
le prix dans les 5 prochaines minutes** (hausse/baisse) et **quelle est la volatilité
attendue**, puis afficher ces résultats dans des dashboards et surveiller la plateforme
en temps réel.

---

## 2. Pourquoi ce projet est un vrai sujet Big Data

Les marchés crypto produisent des événements en permanence :

- chaque transaction (`@trade`) est un événement ;
- chaque minute produit une bougie (`@kline_1m`) ;
- le carnet d'ordres (`@depth20@100ms`) change plusieurs fois par seconde.

Pour 4 paires, on parle de milliers d'événements par minute, avec des données qui
arrivent **dans le désordre** et **en retard**. Un simple script Python qui lit un CSV
ne suffit pas. Il faut :

- un système d'ingestion continu et fiable ;
- un stockage qui garde l'historique et permet de rejouer ;
- un moteur de calcul distribué ;
- de la qualité de données ;
- du machine learning ;
- de l'orchestration ;
- de la visualisation et du monitoring ;
- de la gouvernance.

C'est exactement ce que met en place le projet.

---

## 3. Le cas métier

### 3.1. Question à laquelle on répond

> « Pour chaque paire, à partir de ce qui s'est passé dans les dernières minutes, le
> prix va-t-il monter ou descendre dans 5 minutes ? Et à quel point le marché est-il
> agité ? »

On peut traiter cela de deux façons complémentaires :

- **classification** : le prix monte-t-il à `t + 5 min` ? (`label_up_next` = 0 ou 1) ;
- **régression** : quelle volatilité attendue sur les prochaines minutes ?

Le modèle principal visé est un classifieur Spark MLlib (`GBTClassifier` ou
`RandomForestClassifier`). Un régresseur peut être ajouté pour la volatilité.

### 3.2. Données utilisées

| Type | Source | Ce que ça contient |
|---|---|---|
| Temps réel | WebSocket Binance `wss://stream.binance.com:9443` | trades exécutés, chandeliers 1 min, carnet d'ordres |
| Historique | `data.binance.vision` | archives CSV/ZIP de trades et klines passés |

Les flux temps réel visés :

```text
btcusdt@trade
ethusdt@trade
bnbusdt@trade
solusdt@trade
btcusdt@kline_1m
ethusdt@kline_1m
bnbusdt@kline_1m
solusdt@kline_1m
btcusdt@depth20@100ms
...
```

### 3.3. Ce qu'on ne fait pas

- Pas de trading réel : on ne passe aucun ordre.
- Pas de données personnelles : les flux publics Binance ne contiennent pas de nom,
  d'email ou d'adresse. Le `trade_id` est un identifiant anonyme de transaction.
- Pas de prédiction garantie : le modèle est un outil d'aide à la décision, pas une
  boule de cristal.

---

## 4. L'architecture Kappa, expliquée simplement

### 4.1. Kappa, c'est quoi ?

Dans une architecture **Lambda**, on a deux chemins :

- un chemin **batch** pour l'historique ;
- un chemin **streaming** pour le temps réel ;
- et il faut maintenir deux versions du même calcul.

Dans une architecture **Kappa**, il n'y a qu'un seul moteur : le streaming. L'historique
est simplement rejoué depuis le début du flux. On garde les événements dans Kafka
assez longtemps (7 jours) et on peut relancer les calculs dessus.

### 4.2. Pourquoi Kappa ici ?

- Les données Binance sont **nativement événementielles**.
- On veut le même code pour le temps réel et pour le rejeu.
- La rétention Kafka de 7 jours suffit pour la démonstration.
- On évite de maintenir deux logiques de calcul différentes.

### 4.3. La limite de Kappa

Kafka n'est pas une base de données historique infinie. Si on veut entraîner un modèle
sur 6 mois de données, il faut :

- soit charger les archives `data.binance.vision` et les injecter dans Kafka ;
- soit garder un stockage historique (Delta) et considérer Kafka comme la source de
  replay à court terme.

Le projet accepte ce compromis : Kappa pour le flux et le rejeu récent, archives
historiques pour l'entraînement initial.

---

## 5. Le voyage d'une donnée

```text
Binance WebSocket
      │
      │  NiFi (ConnectWebSocket) ou connecteur équivalent
      ▼
Apache Kafka  (KRaft, rétention 7 jours)
  ├── binance.trades.raw
  ├── binance.klines.raw
  └── binance.depth.raw
      │
      │  Spark Structured Streaming
      ▼
Couche BRONZE  (Delta, MinIO)
  └── payload brut + ingestion_timestamp + source + kafka_offset
      │
      │  Great Expectations + nettoyage
      ▼
Couche SILVER  (Delta, MinIO)
  └── données typées, dédupliquées, prix/volumes DECIMAL(18,8)
      │
      │  Spark
      ▼
Couche GOLD  (Delta, MinIO, partitionnée par symbol)
  ├── market_metrics_1m
  ├── market_metrics_5m
  └── market_metrics_1h
      │
      ├── Spark SQL / Thrift → Superset
      ├── Spark MLlib → modèle → MLflow (intégré par M3)
      └── Prédictions → gold.ml_predictions → Superset
```

À côté :

- **Airflow** déclenche et surveille les traitements ;
- **Prometheus + Grafana** surveillent le débit, le lag Kafka et les alertes ;
- **MinIO** stocke les tables Delta et les artefacts ;
- **OpenMetadata / catalogue** documente le lignage ;
- **RBAC + politiques de rétention** protègent et nettoient les données.

---

## 6. Les trois couches du Lakehouse

### 6.1. Bronze — les données brutes

On copie les messages Binance tels quels dans Delta, sans les transformer.

On ajoute seulement des métadonnées techniques :

- `ingestion_timestamp` : quand la plateforme a reçu le message ;
- `source` : `binance_ws` ;
- `kafka_offset` : la position du message dans Kafka.

Pourquoi ? Parce qu'on doit pouvoir :

- auditer ce qui est arrivé ;
- rejouer ;
- corriger un bug de parsing sans avoir perdu l'original.

### 6.2. Silver — les données propres

On applique les règles de qualité :

- prix > 0 ;
- quantité > 0 ;
- symbole autorisé ;
- `event_time` pas dans le futur ;
- `trade_id` unique.

Les lignes invalides sont mises de côté dans une table de quarantaine
(`bronze_quarantine`). Les lignes valides sont typées en `DECIMAL(18,8)` et
dédupliquées.

### 6.3. Gold — les données métier

On agrège les trades par fenêtres :

- 1 minute : features fines pour le ML ;
- 5 minutes : dashboards Superset ;
- 1 heure : vision plus lissée / analyse de régime.

Pour chaque fenêtre et chaque symbole, on calcule :

- `open_price`, `high_price`, `low_price`, `close_price` ;
- `total_volume`, `quote_volume` ;
- `vwap` ;
- `buy_volume`, `sell_volume`, `buy_sell_ratio` ;
- `volatility` ;
- `order_book_imbalance` (déséquilibre du carnet, à partir du depth Silver) ;
- `trade_count`.

C'est la table que regardent Superset et le ML.

---

## 7. La qualité des données

La qualité est placée **avant** l'écriture Silver, pas après.

```text
Bronze → [Great Expectations] → valides → Silver
                            └→ invalides → quarantaine
```

Règles demandées :

| Règle | Exemple de contrôle |
|---|---|
| Prix positif | `price > 0` |
| Quantité positive | `quantity > 0` |
| Symbole connu | dans `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT` |
| Symbole non nul | `symbol IS NOT NULL` |
| Date cohérente | `event_time <= now()` |
| Unicité | un seul enregistrement par `(symbol, trade_id)` |

L'objectif est de pouvoir répondre à : « combien de lignes sont rejetées, pourquoi, et
depuis quand ? »

---

## 8. Le Machine Learning

### 8.1. Ce que le modèle reçoit en entrée

À partir de Gold, on construit des features :

- **lags** : prix et volumes des minutes précédentes ;
- **moyennes mobiles** : SMA et EMA ;
- **RSI** : force relative du marché ;
- **bandes de Bollinger** : prix et volatilité ;
- **déséquilibre achat/vente** : volumes acheteurs vs vendeurs ;
- **imbalance du carnet d'ordres** : pression côté bid vs ask ;
- **volatilité** et volume relatif.

### 8.2. Ce que le modèle doit prédire

Le label est construit avec le futur :

```text
label_up_next = 1 si close_price(t + 5 min) > close_price(t), sinon 0
```

On peut aussi prédire un mouvement « significatif » (par exemple +0,1 %) ou la
volatilité future.

### 8.3. Pourquoi un découpage chronologique ?

Il ne faut jamais mélanger aléatoirement passé et futur. Sinon le modèle apprend des
informations du futur et les scores sont faussés.

On découpe donc :

```text
train : les premières 70 %
validation : les 15 % suivantes
test : les 15 % dernières
```

### 8.4. Suivi avec MLflow

MLflow enregistre :

- les paramètres du modèle ;
- les métriques (AUC-ROC, F1, précision/rappel, RMSE) ;
- les features utilisées ;
- le modèle et ses artefacts ;
- la version promue en production.

Cela permet de comparer deux entraînements et de revenir en arrière.

> Dans la répartition mise à jour, **M3** déploie MLflow et branche le suivi
> (runs, métriques, Model Registry). **M2** fournit les scripts autonomes
> d'entraînement, d'évaluation et de backtest, avec une interface claire
> (paramètres, métriques, chemin du modèle).

---

## 9. L'orchestration avec Airflow

Airflow ne traite pas les données lui-même. Il déclenche et surveille les traitements :

- vérifier que NiFi et Spark streaming tournent ;
- lancer les contrôles Great Expectations ;
- lancer le reprocess Gold ;
- réentraîner le modèle périodiquement ;
- lancer l'inférence batch ;
- promouvoir un modèle si ses métriques sont meilleures ;
- appliquer la politique de rétention / `VACUUM`.

Les DAGs envisagés :

```text
binance_pipeline          : qualité → Gold → ML → inférence
binance_retraining        : réentraînement + comparaison MLflow
binance_kappa_replay      : rejeu Kafka → Silver → Gold
binance_governance        : VACUUM, rétention, contrôle RBAC
```

---

## 10. La restitution

### 10.1. Superset — le dashboard métier

Superset se connecte à Spark SQL via Thrift Server (port 10000). Il affiche :

- l'évolution des prix et volumes par paire ;
- la comparaison des performances entre BTC, ETH, BNB et SOL ;
- les prédictions du modèle face à la réalité ;
- le taux d'anomalies / de rejets qualité.

### 10.2. Grafana + Prometheus — le monitoring technique

Grafana surveille la plateforme :

- débit de messages par seconde ;
- lag Kafka (retard de consommation) ;
- état des conteneurs et des jobs ;
- alertes de volatilité ou d'arrêt du flux.

C'est le tableau de bord de l'exploitation, pas celui du métier.

---

## 11. Gouvernance, sécurité et RGPD

### 11.1. Catalogue et lignage

Un catalogue (OpenMetadata ou Hive Metastore documenté) doit répondre à :

- d'où vient une table ?
- qui la produit ?
- qui la consomme ?
- quelles transformations ont été appliquées ?

Le lignage attendu va de Kafka jusqu'à Superset, en passant par Bronze, Silver, Gold et
les prédictions.

### 11.2. Sécurité

- comptes MinIO séparés pour l'ingestion, les jobs et les analystes ;
- politiques RBAC en lecture/écriture ;
- secrets hors du code (`.env`, Docker secrets, coffre-fort en production) ;
- pas de commit de clés.

### 11.3. RGPD

Les données Binance publiques ne contiennent pas de données personnelles :

- pas de nom, email, téléphone ou adresse ;
- `trade_id` est un identifiant anonyme de transaction ;
- pas de profilage d'une personne.

Même si le RGPD ne s'applique pas directement, le projet documente :

- une analyse d'impact (PIA) expliquant l'absence de PII ;
- une politique de rétention ;
- une procédure de purge (`VACUUM` Delta + rétention Kafka) ;
- et, si on ajoute des traders fictifs pour la démonstration, un hachage des
  identifiants et une procédure d'effacement.

---

## 12. Le rôle de chacun

| Membre | Périmètre | Principaux livrables |
|---|---|---|
| **Membre 1** | Ingestion, Bronze/Silver, qualité | NiFi, Kafka, Bronze, Silver, Great Expectations |
| **Membre 2** | Gold, analytique, ML | `build_gold_metrics.py`, Cube Thrift, features, MLlib, backtest, scripts d'inférence |
| **Membre 3** | Orchestration, MLOps, restitution, gouvernance | Airflow, intégration MLflow + Model Registry, Superset, Grafana, catalogue, RGPD |

Le travail est découpé pour que chacun puisse avancer sans attendre les autres, grâce
aux mocks et aux contrats de données.

---

## 13. Où en est le projet aujourd'hui ?

### 13.1. Ce qui est opérationnel

- Mock Silver de 50 000 trades, au schéma du contrat ;
- mock depth de 9 928 snapshots de carnet ;
- upload des deux mocks en Delta dans MinIO via S3A ;
- tables Gold 1 min, 5 min et 1 h, partitionnées par symbole, avec imbalance et spread ;
- modes `stream` et `reprocess` pour Gold ;
- Spark Thrift Server exposant Gold en SQL (port 10000) ;
- feature engineering (rendements, SMA/EMA, RSI, volume, label t+5) ;
- entraînement MLlib GBT/RF avec split chronologique, évaluation et backtest ;
- inférence batch vers `gold.ml_predictions` ;
- catalogue de métadonnées et lignage (JSON source + tables Delta `governance.*`) ;
- contrôles qualité Spark historisés dans `governance.quality_results` ;
- RBAC MinIO et PIA RGPD documentée ;
- rétention et VACUUM Delta ;
- orchestration Airflow testée (pipeline M2 + gouvernance) ;
- MLflow : runs et modèle `binance_direction_gbt` enregistrés ;
- Superset : connexion Thrift, dataset et dashboard initial ;
- Prometheus + cAdvisor + Kafka Exporter + dashboard Grafana ;
- NiFi connecté au WebSocket Binance réel (4 paires `@trade`) → Kafka → Bronze → Silver → Gold dédié ;
- 35 814 trades réels traités lors du test du 22/12/2026 ;
- validation par requêtes Spark SQL ;
- documentation de démarrage et de dépannage.

### 13.2. Ce qui est prévu mais pas encore opérationnel

- Great Expectations ;
- streams NiFi `@kline` et `@depth` (le stream `@trade` est validé) ;
- depth réel dans Silver/Gold ;
- validation visuelle complète des dashboards Superset/Grafana ;
- alertes Prometheus et métriques JMX Spark ;
- OpenMetadata complet (le catalogue local est exportable) ;
- activation de GX dans l’image Spark.

Autrement dit : **le périmètre M2, l'intégration M3, la gouvernance et l'ingestion
NiFi réelle des trades fonctionnent ; les dashboards complets et les autres flux
NiFi restent à finaliser.**

---

## 14. Le scénario de démonstration

1. NiFi consomme le WebSocket Binance et publie dans Kafka.
2. Spark lit Kafka et écrit Bronze.
3. Great Expectations valide et route les erreurs en quarantaine.
4. Silver est mise à jour.
5. Gold 1 min / 5 min / 1 h est recalculé.
6. Spark Thrift expose Gold à Superset.
7. Grafana montre le débit et le lag.
8. Le modèle ML produit une prédiction.
9. On change une règle de calcul, on rejoue Kafka depuis `earliest`, et on montre que
   Silver et Gold sont reconstruits.

---

## 15. Ce qu'il faut retenir

- Le projet transforme un flux d'événements en tables analytiques fiables.
- Kappa évite de maintenir deux chaînes batch/streaming.
- Delta Lake apporte des transactions et la possibilité de rejouer.
- MinIO rend l'architecture portable sans cloud.
- La qualité et la gouvernance ne sont pas des options : elles sont dans le pipeline.
- Le ML n'est utile que si les données sont propres et si le découpage temporel est
  respecté.

Pour la suite technique, lire [PROJET_EXPLICATION_DETAILLEE.md](PROJET_EXPLICATION_DETAILLEE.md).  
Pour voir ce qui a déjà été construit et les problèmes rencontrés, lire
[RETOUR_EXPERIENCE.md](RETOUR_EXPERIENCE.md).
