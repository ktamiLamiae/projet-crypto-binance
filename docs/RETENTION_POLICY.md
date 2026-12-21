# Politique de rétention et de purge

**Objet** : définir combien de temps les données sont conservées, où, et comment elles sont purgées.  
**Implémentation locale** : `governance/retention_policy.json` + `spark_jobs/retention_vacuum.py` + script `scripts/run_retention.ps1`.

---

## 1. Durées de rétention

| Donnée | Support | Rétention cible | Purge |
|---|---|---|---|
| Messages Kafka | Kafka | 7 jours | `log.retention.hours=168` |
| Bronze trades | Delta / MinIO | 30 jours | VACUUM + suppression partition |
| Silver trades | Delta / MinIO | 90 jours | VACUUM |
| Silver depth | Delta / MinIO | 30 jours | VACUUM |
| Quarantaine | Delta / MinIO | 30 jours | VACUUM |
| Gold 1m / 5m / 1h | Delta / MinIO | 365 jours | VACUUM |
| Features ML | Delta / MinIO | 365 jours | VACUUM |
| Prédictions | Delta / MinIO | 365 jours | VACUUM |
| Runs ML | Delta / MinIO | 730 jours | VACUUM |
| Résultats qualité | Delta / MinIO | 730 jours | VACUUM |
| Catalogue / lignage | Delta / MinIO | 730 jours | VACUUM |

Les mocks de développement ont une rétention de 90 jours.

---

## 2. Fichiers Delta et VACUUM

Delta conserve les anciens fichiers Parquet lors des `overwrite` / `delete` / `merge`. Ils ne sont plus lus par la table, mais occupent encore MinIO.

`VACUUM` supprime les fichiers qui ne sont plus référencés et plus nécessaires à la rétention.

Important :

- VACUUM ne supprime pas les lignes actives ;
- il supprime les fichiers historiques ;
- il casse le time travel au-delà de la durée de rétention ;
- il ne faut jamais utiliser une rétention trop courte par rapport aux lecteurs (streams, batchs, dashboards).

---

## 3. Configuration locale

`governance/retention_policy.json` contient les tables et leur rétention en heures.

Exemple :

```json
{
  "id": "gold.market_metrics_5m",
  "path": "s3a://lakehouse/gold/market_metrics_5m",
  "retention_hours": 8760
}
```

Exécution :

```powershell
# Une table (démo)
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts\run_retention.ps1 `
  -Only gold.market_metrics_5m

# Toutes les tables de la politique
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts\run_retention.ps1
```

Le job `retention_vacuum.py` utilise Spark SQL `VACUUM ... RETAIN N HOURS`. La configuration Delta standard interdit une rétention inférieure à 168 heures.

---

## 4. Kafka

Le compose configure :

```text
KAFKA_LOG_RETENTION_HOURS=168
```

Kafka supprime automatiquement les segments de log plus anciens. C’est la fenêtre de rejeu Kappa.

La rétention Kafka doit rester cohérente avec le rejeu attendu. Si un rejeu plus long est nécessaire, il faut réinjecter les archives `data.binance.vision`.

---

## 5. Purge RGPD

En l’absence de PII, il n’y a pas de demande d’effacement individuelle dans le périmètre actuel.

Si des identifiants de traders fictifs sont ajoutés :

1. Identifier les lignes concernées.
2. Supprimer dans Bronze, Silver, Gold, features et prédictions.
3. Exécuter `VACUUM` sur chaque table.
4. Purger les checkpoints et sauvegardes concernés.
5. Conserver une preuve d’effacement dans l’audit.
6. Vérifier qu’aucune donnée n’est restée dans les logs.

---

## 6. Planification recommandée

- VACUUM quotidien ou hebdomadaire pour les tables courantes ;
- purge des archives Kafka selon la rétention ;
- audit mensuel des volumes et des accès ;
- revue de la politique de rétention deux fois par an.

Le DAG `binance_governance` peut être étendu avec une tâche de VACUUM planifiée. En l’état, le VACUUM est lancé manuellement via `scripts/run_retention.ps1`.
