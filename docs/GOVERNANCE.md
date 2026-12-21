# Data Governance — Métadonnées, lignage, qualité, sécurité et RGPD

**Périmètre** : gouvernance du Lakehouse Binance (M1 + M2 + M3).  
**Choix local** : catalogue de métadonnées versionné + tables Delta de gouvernance, plutôt qu’un déploiement OpenMetadata complet (trop lourd pour la RAM disponible).

---

## 1. Vue d’ensemble

```text
                    ┌─────────────────────────────┐
                    │ governance/catalog.json     │
                    │ propriétaires, schémas,     │
                    │ classification, rétention   │
                    └──────────────┬──────────────┘
                                   │ publish_governance_catalog.py
                                   ▼
                    ┌─────────────────────────────┐
                    │ s3a://lakehouse/governance/ │
                    │  catalog                    │
                    │  lineage                    │
                    │  quality_results            │
                    └──────────────┬──────────────┘
                                   │
          ┌────────────────────────┼─────────────────────────┐
          ▼                        ▼                         ▼
   Spark Thrift / Superset   OpenMetadata (export)     Airflow governance DAG
```

Les sources de vérité sont dans `governance/` :

| Fichier | Rôle |
|---|---|
| `catalog.json` | métadonnées des datasets |
| `lineage.json` | edges de lignage |
| `quality_rules.json` | contrôles qualité |
| `retention_policy.json` | durées et tables à purger |
| `minio/policies/*.json` | politiques RBAC |
| `minio/setup_rbac.sh` | création des utilisateurs/politiques |
| `generate_lineage.py` | génération de `docs/DATA_LINEAGE.md` |

---

## 2. Métadonnées

Chaque dataset est décrit par :

- identifiant, nom, couche (Bronze/Silver/Gold/Governance) ;
- propriétaire (M1, M2, M3) ;
- description métier ;
- format et emplacement S3A ;
- classification (`public`, `internal`) ;
- présence de PII (`contains_pii`) ;
- durée de rétention ;
- colonnes de partitionnement ;
- dépendances amont/aval ;
- règles qualité associées.

Le catalogue contient 15 datasets, dont :

- `mock.silver.trades`, `mock.silver.depth` ;
- `bronze.trades`, `silver.trades`, `silver.depth`, `quarantine.trades` ;
- `gold.market_metrics_1m/5m/1h` ;
- `gold.ml_features_1m`, `gold.ml_runs`, `gold.ml_predictions` ;
- `governance.quality_results`, `governance.catalog`, `governance.lineage`.

Publication :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_governance.ps1
```

Le job `publish_governance_catalog.py` aplatit le JSON et écrit :

```text
s3a://lakehouse/governance/catalog   (15 lignes)
s3a://lakehouse/governance/lineage   (37 edges)
```

Le format JSON reste la source de vérité, ce qui permet de l’exporter plus tard vers OpenMetadata ou DataHub.

---

## 3. Data Lineage

Le lignage couvre :

```text
Binance WebSocket trades
  → NiFi
  → Kafka binance.trades.raw
  → Bronze trades
  → Silver trades
  → Gold 1m / 5m / 1h
  → Features ML
  → Modèle GBT
  → Prédictions
  → Spark Thrift
  → Superset
```

Il couvre aussi :

- la quarantaine (`bronze.trades → quarantine.trades`) ;
- le mock depth (`mock.silver.depth → gold.*`) ;
- le mock trades (`mock.silver.trades → gold.*`) ;
- les contrôles qualité (`gold.* → governance.quality_results`) ;
- les runs ML (`gold.ml_runs → mlflow`) ;
- l’export du catalogue vers OpenMetadata.

Le diagramme Mermaid est généré dans [DATA_LINEAGE.md](DATA_LINEAGE.md) à partir de `lineage.json` :

```powershell
python governance\generate_lineage.py
```

Le lignage est également stocké dans Delta :

```text
s3a://lakehouse/governance/lineage
```

---

## 4. Data Quality

### 4.1. Moteur de contrôle

Le job `spark_jobs/data_quality.py` lit `quality_rules.json` et exécute chaque requête Spark SQL. Chaque règle retourne une métrique `value`, comparée à un seuil avec un opérateur (`==`, `>`, `>=`, etc.).

Résultat historisé dans :

```text
s3a://lakehouse/governance/quality_results
```

Colonnes principales : `check_name`, `dataset`, `layer`, `metric`, `operator`, `threshold`, `passed`, `status`, `severity`, `checked_at`, `error`.

### 4.2. Règles
26 contrôles couvrent :

- **Mock Silver** : non vide, unicité `trade_id`, prix/quantité positifs, symboles autorisés, cohérence `quote_volume = price × quantity` ;
- **Mock depth** : non vide, `best_bid < best_ask` ;
- **Gold** : non vide, invariants OHLC, `buy_volume + sell_volume = total_volume`, VWAP dans `[low, high]`, présence de l’order book imbalance ;
- **Features** : non vide, label binaire 0/1, RSI dans `[0, 100]` ;
- **Prédictions** : non vide, probabilité dans `[0, 1]`, `model_version` renseignée ;
- **Bronze/Silver réels** : règles optionnelles, marquées `SKIPPED` tant que l’ingestion réelle n’a pas produit les tables.

### 4.3. Résultats

Dernier run :

```text
26 contrôles
24 PASS
 2 SKIPPED (Bronze/Silver réels absents)
 0 FAIL
```

Les 2 règles optionnelles sont :

```text
bronze_trades_not_empty_optional
silver_not_empty_optional
```

### 4.4. Cas réel détecté et corrigé

Le premier passage du contrôle `mock_silver_quote_consistent` a détecté :

```text
49 847 lignes incohérentes
```

Cause : le générateur calculait `quote_volume = price × quantity` avant d’arrondir `price` et `quantity` à 8 décimales.

Correction : arrondir `price` et `quantity` d’abord, puis calculer le notionnel. Les mocks, Gold et le ML ont été régénérés. Le contrôle repasse à **0**.

C’est exactement l’objectif de la qualité : détecter, corriger, prouver.

### 4.5. Great Expectations

Le fichier `great_expectations/gx_validation.py` est adapté au schéma M2 et utilisé par `bronze_to_silver.py` **si** GX est installé. L’image Spark du projet utilise Python 3.8, incompatible avec GX 1.25 (Python ≥ 3.10). Les règles Spark restent actives ; GX peut être activé dans une image Python ≥ 3.10.

---

## 5. Sécurité — RBAC MinIO

Cinq comptes techniques sont créés :

| Utilisateur | Rôle | Droits |
|---|---|---|
| `ingestion` | NiFi / Bronze | écriture dans `bronze/*` |
| `etl` | Spark Bronze→Silver→Gold | lecture Bronze, écriture Silver/Gold/Quarantine/checkpoints |
| `mlops` | ML | lecture Gold, écriture `models/*`, `gold/ml_*` |
| `analyst` | BI | lecture seule `gold/*` et `governance/quality_results/*` |
| `auditor` | Audit / gouvernance | lecture seule `governance/*` et `gold/*` |

Création :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup_minio_rbac.ps1
```

Test effectué :

- `analyst` peut lister `gold/` ;
- `analyst` ne peut pas lister `bronze/` ;
- `analyst` ne peut pas écrire dans `gold/`.

Les scripts M2 acceptent `-UseRbac` :

- `run_gold.ps1 -UseRbac` utilise le compte `etl` ;
- `run_ml_pipeline.ps1 -UseRbac` utilise le compte `mlops`.

Les deux parcours ont été exécutés avec succès.

Détails et recommandations : [SECURITY.md](SECURITY.md).

---

## 6. RGPD

Les données Binance publiques ne contiennent pas de PII :

- pas de nom, email, adresse, téléphone ;
- `trade_id` est un identifiant de transaction, pas une personne ;
- les prédictions sont agrégées par paire et par fenêtre.

Une analyse d’impact (PIA) est rédigée dans [PIA_RGPD.md](PIA_RGPD.md). Elle couvre :

- la nature des données ;
- les finalités ;
- la base légale ;
- les droits des personnes ;
- les mesures de sécurité ;
- les risques et la conclusion.

Si des traders fictifs sont ajoutés plus tard pour démontrer le droit à l’effacement :

- hacher les identifiants (`SHA-256` + sel) ;
- limiter l’accès ;
- documenter la procédure de suppression ;
- exécuter `VACUUM` après suppression.

---

## 7. Rétention et purge

Politique : [RETENTION_POLICY.md](RETENTION_POLICY.md).

- Kafka : 7 jours ;
- Bronze : 30 jours ;
- Silver : 90 jours ;
- Gold / features / prédictions : 365 jours ;
- runs ML / qualité / catalogue : 730 jours.

Implémentation locale : `governance/retention_policy.json` + `spark_jobs/retention_vacuum.py`.

```powershell
# VACUUM d'une table (démo)
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_retention.ps1 `
  -Only gold.market_metrics_5m

# VACUUM de toutes les tables de la politique
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_retention.ps1
```

Attention : VACUUM supprime les anciens fichiers Delta. La rétention doit rester supérieure à la fenêtre de time travel et aux besoins de rejeu.

---

## 8. Orchestration

Le DAG `binance_governance` (Airflow) enchaîne :

```text
run_data_quality → publish_catalog_and_lineage
```

Fichier : `airflow/dags/governance_dag.py`.

Le DAG est planifié quotidiennement à 02:00. Il a été exécuté de bout en bout avec
`airflow dags test` : les deux tâches sont passées en `SUCCESS`.

Le DAG `binance_pipeline` (Gold → features → train → MLflow → inférence) a également été
exécuté avec succès via Airflow. Le Spark Thrift Server est limité à 2 cœurs
(`spark.cores.max=2`) pour laisser des ressources aux jobs Airflow.

---

## 9. Requêtes d’audit

Exemples via Spark Thrift :

```sql
-- Derniers contrôles en échec
SELECT check_name, dataset, metric, severity, checked_at
FROM delta.`s3a://lakehouse/governance/quality_results`
WHERE status = 'FAIL';

-- Datasets contenant des données personnelles
SELECT id, classification, retention_days
FROM delta.`s3a://lakehouse/governance/catalog`
WHERE contains_pii = true;

-- Lignage des données Gold
SELECT source, target, transformation
FROM delta.`s3a://lakehouse/governance/lineage`
WHERE target LIKE 'gold.%';
```

---

## 10. Limites

- Pas de serveur OpenMetadata complet : catalogue JSON + Delta, exportable.
- GX non actif dans l’image actuelle (Python 3.8).
- RBAC créé et testé pour `analyst` ; les jobs locaux utilisent encore le compte root par simplicité.
- TLS MinIO non activé en local.
- Rétention : script VACUUM fourni ; planification Airflow à ajouter pour un usage réel.
- Les DAGs `binance_governance` et `binance_pipeline` ont été exécutés en mode mocks.

---

## 11. Fichiers

| Fichier | Rôle |
|---|---|
| `governance/catalog.json` | métadonnées |
| `governance/lineage.json` | lignage |
| `governance/quality_rules.json` | règles qualité |
| `governance/retention_policy.json` | rétention |
| `governance/minio/policies/*.json` | politiques RBAC |
| `governance/minio/setup_rbac.sh` | création RBAC |
| `governance/generate_lineage.py` | génération Mermaid |
| `spark_jobs/data_quality.py` | contrôles qualité |
| `spark_jobs/publish_governance_catalog.py` | publication catalogue/lignage |
| `spark_jobs/retention_vacuum.py` | VACUUM |
| `scripts/run_governance.ps1` | qualité + catalogue + lignage |
| `scripts/setup_minio_rbac.ps1` | RBAC MinIO |
| `scripts/run_retention.ps1` | VACUUM |
| `airflow/dags/governance_dag.py` | orchestration gouvernance |
