# Sécurité et contrôle d’accès

**Périmètre** : MinIO, secrets, réseau, comptes techniques et bonnes pratiques.  
**Statut** : RBAC MinIO créé et testé pour le rôle `analyst` ; les jobs locaux utilisent encore le compte root pour simplifier la démonstration.

---

## 1. Principes

1. **Moindre privilège** : chaque usage a un compte dédié et des droits limités à ses préfixes.
2. **Séparation des rôles** : ingestion, ETL, ML, analyste et audit ne partagent pas les mêmes droits.
3. **Secrets hors du code** : `.env` n’est pas versionné ; les mots de passe sont remplacés avant toute démonstration.
4. **Traçabilité** : les mots de passe et noms de comptes ne doivent jamais apparaître dans les logs ou les commits.

---

## 2. Comptes et politiques MinIO

### 2.1. Matrice des droits

| Utilisateur | Rôle | Lecture | Écriture |
|---|---|---|---|
| `ingestion` | NiFi / Bronze | `bronze/*` | `bronze/*` |
| `etl` | Spark Bronze→Silver→Gold | `bronze/*`, `silver/*`, `gold/*`, `quarantine/*`, `_checkpoints/*` | `silver/*`, `gold/*`, `quarantine/*`, `_checkpoints/*` |
| `mlops` | ML | `gold/*` | `models/*`, `gold/ml_features_1m/*`, `gold/ml_runs/*`, `gold/ml_predictions/*` |
| `analyst` | Superset / BI | `gold/*`, `governance/quality_results/*` | aucun |
| `auditor` | Audit / gouvernance | `governance/*`, `gold/*` | aucun |

Les politiques sont dans `governance/minio/policies/`.

### 2.2. Création

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup_minio_rbac.ps1
```

Le script lit les mots de passe dans `.env` :

```env
MINIO_RBAC_INGESTION_PASSWORD=...
MINIO_RBAC_ETL_PASSWORD=...
MINIO_RBAC_ML_PASSWORD=...
MINIO_RBAC_ANALYST_PASSWORD=...
MINIO_RBAC_AUDITOR_PASSWORD=...
```

### 2.3. Tests réalisés

Avec le compte `analyst` :

- ✅ lecture de `lakehouse/gold` ;
- ❌ lecture de `lakehouse/bronze` : `Access Denied` ;
- ❌ écriture dans `lakehouse/gold` : `Insufficient permissions` ;
- ❌ écriture/lecture d’un objet hors périmètre.

Cela confirme que la politique est réellement appliquée par MinIO, et pas seulement déclarée.

Avec les comptes techniques, les scripts savent maintenant utiliser le RBAC :

```powershell
# Gold avec le compte etl
powershell.exe -File scripts\run_gold.ps1 -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth -UseRbac

# Features + ML + inférence avec le compte mlops
powershell.exe -File scripts\run_ml_pipeline.ps1 -UseRbac
```

Tests effectués :

- `etl` : Gold 1 min / 5 min / 1 h recalculé sans erreur ;
- `mlops` : features, entraînement, modèle, runs et prédictions écrits sans erreur.

Les warnings `AccessDenied: gold/` émis par Spark lors des overwrites concernent
un marqueur de préfixe et n'empêchent pas les écritures dans les sous-préfixes
autorisés.

### 2.4. Compte root

Le compte `MINIO_ROOT_USER` reste utilisé par les scripts locaux M2 et par les conteneurs Spark.  
En production :

- créer des comptes de service distincts pour Spark, Airflow, MLflow, Superset ;
- ne jamais mettre le compte root dans une variable d’environnement d’application ;
- faire tourner les clés ;
- restreindre la console d’administration.

---

## 3. Secrets

- `.env` est ignoré par Git.
- `.env.example` ne contient que des placeholders.
- Pour un environnement réel :
  - Docker secrets ;
  - HashiCorp Vault ;
  - AWS Secrets Manager / SSM ;
  - Kubernetes Secrets avec chiffrement au repos.
- Ne pas stocker les mots de passe dans les DAGs, notebooks, images Docker ou fichiers de configuration versionnés.
- Ne pas afficher les secrets dans les logs Airflow/Spark.

---

## 4. Réseau et chiffrement

### 4.1. Réseau Docker

- réseau dédié `bigdata-net` ;
- les services ne sont accessibles qu’aux conteneurs du réseau ;
- ports exposés uniquement pour la démonstration locale (9000, 9001, 7077, 8081, 10000, 8080, 5000, 9090, 3000, 8088).

### 4.2. TLS

En local, MinIO est en HTTP. En production :

- activer TLS sur MinIO ;
- utiliser `s3a://` avec SSL ;
- activer S3A `fs.s3a.connection.ssl.enabled=true` ;
- ne pas exposer la console sur Internet ;
- placer un reverse proxy authentifié devant Superset/Airflow.

### 4.3. Chiffrement au repos

MinIO peut chiffrer les objets côté serveur (SSE-S3 ou KMS). Les volumes Docker ne sont pas chiffrés par défaut. Pour un environnement sensible :

- chiffrement des disques ;
- clés gérées par KMS/Vault ;
- sauvegardes chiffrées.

---

## 5. Audit et journalisation

À mettre en place en production :

- audit logs MinIO ;
- logs d’accès Airflow ;
- logs Spark et Kafka ;
- conservation des logs d’audit selon la politique de rétention ;
- alertes sur accès refusés, suppression de fichiers, échecs qualité.

Le projet conserve déjà :

- l’historique des contrôles qualité dans `governance/quality_results` ;
- les métriques ML dans `gold.ml_runs` ;
- le lignage et les métadonnées dans `governance/catalog` et `governance/lineage`.

---

## 6. Gestion des incidents

Procédure recommandée :

1. désactiver le compte compromis (`mc admin user disable`) ;
2. révoquer les clés ;
3. faire tourner les secrets ;
4. vérifier les accès et les objets modifiés ;
5. restaurer depuis une sauvegarde si nécessaire ;
6. documenter l’incident et la remédiation.

---

## 7. Limites connues

- Root MinIO utilisé par les jobs locaux.
- TLS non activé.
- Pas de KMS/Vault.
- Pas d’antivirus ni de WAF.
- Pas de politique de rotation automatique des secrets.
- Le contrôle d’accès aux interfaces Airflow/MLflow/Superset n’est pas durci dans le cadre local.
