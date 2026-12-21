"""Applique la politique de rétention Delta (VACUUM).

Lit `governance/retention_policy.json` et exécute VACUUM sur chaque table avec
la durée de rétention configurée. À planifier dans Airflow (tâche mensuelle ou
quotidienne) et à exécuter avec prudence : VACUUM supprime les anciens fichiers.
"""
from __future__ import annotations

import argparse
import json

from common import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="VACUUM des tables Delta")
    parser.add_argument(
        "--policy-path", default="/opt/governance/retention_policy.json"
    )
    parser.add_argument("--only", default=None, help="Limiter à un dataset id")
    args = parser.parse_args()

    with open(args.policy_path, encoding="utf-8") as handle:
        policy = json.load(handle)

    spark = get_spark("retention_vacuum")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set(
        "spark.databricks.delta.retentionDurationCheck.enabled", "true"
    )

    for table in policy["tables"]:
        if args.only and table["id"] != args.only:
            continue
        hours = int(table["retention_hours"])
        print(f"VACUUM {table['id']} (rétention {hours} h) ...")
        try:
            spark.sql(f"VACUUM delta.`{table['path']}` RETAIN {hours} HOURS")
            print(f"OK {table['id']}")
        except Exception as exc:  # table absente ou erreur Delta
            print(f"ERREUR {table['id']}: {str(exc).splitlines()[0]}")
    spark.stop()


if __name__ == "__main__":
    main()
