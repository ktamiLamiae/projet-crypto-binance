# Gouvernance — sources et scripts

| Fichier | Rôle |
|---|---|
| `catalog.json` | métadonnées des datasets |
| `lineage.json` | graphe de lignage |
| `quality_rules.json` | règles de qualité Spark SQL |
| `retention_policy.json` | durées de rétention et tables à purger |
| `generate_lineage.py` | génère `docs/DATA_LINEAGE.md` |
| `minio/policies/*.json` | politiques RBAC MinIO |
| `minio/setup_rbac.sh` | création des comptes/politiques |

Documentation :

- [Vue d’ensemble](../docs/GOVERNANCE.md)
- [PIA RGPD](../docs/PIA_RGPD.md)
- [Sécurité](../docs/SECURITY.md)
- [Rétention](../docs/RETENTION_POLICY.md)
- [Lignage](../docs/DATA_LINEAGE.md)

Commandes :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ..\scripts\run_governance.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ..\scripts\setup_minio_rbac.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ..\scripts\run_retention.ps1 -Only gold.market_metrics_5m
```
