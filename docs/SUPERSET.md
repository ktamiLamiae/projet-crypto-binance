# Superset — Cube analytique et dashboards

**Service** : `superset` (profil `viz`), port 8088  
**Source SQL** : Spark Thrift Server `spark-thrift:10000`  
**URL** : http://localhost:8088

---

## 1. Chaîne analytique

```text
Gold Delta (MinIO)
  → Spark Thrift Server (port 10000)
  → Superset (SQLAlchemy / PyHive)
  → Dataset virtuel
  → Chart
  → Dashboard
```

---

## 2. Configuration réalisée

### 2.1. Base Superset

Le volume `superset-data` contient la base SQLite de Superset.

Initialisation :

```powershell
docker compose --profile viz run --rm superset superset db upgrade
docker compose --profile viz run --rm superset superset fab create-admin `
  --username admin --firstname Admin --lastname User `
  --email admin@example.com --password admin
docker compose --profile viz run --rm superset superset init
docker compose --profile viz up -d superset
```

### 2.2. Connexion Spark Thrift

Connexion créée dans Superset :

```text
Nom              : Spark Thrift
SQLAlchemy URI   : hive://spark@spark-thrift:10000/default
```

Test de connexion via l'API Superset :

```text
POST /api/v1/database/test_connection/
Résultat : {"message": "OK"}
```

### 2.3. Dataset virtuel

Le dataset `gold_market_metrics_5m` est un dataset SQL (vue virtuelle) :

```sql
SELECT symbol, window_start, close_price, vwap, buy_sell_ratio,
       volatility_5m, order_book_imbalance, trade_count
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`
```

Les colonnes sont détectées automatiquement (`window_start` est typée timestamp).

### 2.4. Chart et dashboard

- Chart : `Gold 5 min - extrait`
- Dashboard : `Binance - Gold et predictions` (id 1)

URL directe :

**http://localhost:8088/superset/dashboard/1/**

Identifiants locaux :

```text
admin / admin
```

À changer avant toute démonstration publique.

---

## 3. Utilisation

1. ouvrir http://localhost:8088 ;
2. se connecter avec `admin/admin` ;
3. ouvrir `Dashboards → Binance - Gold et predictions` ;
4. ou aller dans `SQL Lab → SQL Editor`, choisir la base `Spark Thrift` et exécuter :

```sql
SELECT symbol, window_start, close_price, vwap, buy_sell_ratio,
       volatility_5m, order_book_imbalance, trade_count
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`
ORDER BY window_start DESC
LIMIT 50;
```

---

## 4. Vérifications effectuées

- Superset `/login` → 200 ;
- création de la base Spark Thrift ;
- test de connexion → OK ;
- création du dataset virtuel Gold 5 min ;
- création du chart table ;
- création du dashboard avec le chart ;
- dashboard accessible (redirection vers l'authentification).

---

## 5. Limites

- Un seul chart/dashboard a été créé automatiquement ; les dashboards métier complets (comparaison par actif, prédictions vs réalité, anomalies) restent à composer dans l'UI.
- Le dashboard n'a pas été testé visuellement dans un navigateur ; l'API et les objets Superset sont validés.
- Superset utilise SQLite en local ; PostgreSQL est recommandé en production.
- `SUPERSET_SECRET_KEY` est dans `.env` (non versionné) ; ne pas utiliser la valeur de démonstration en production.
