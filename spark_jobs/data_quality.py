"""Contrôles qualité Data Governance (Spark SQL).

Lit `governance/quality_rules.json`, exécute chaque requête (qui retourne une
colonne `value`), compare au seuil et historise le résultat dans
`s3a://lakehouse/governance/quality_results`.

Les règles marquées `optional: true` sont ignorées (SKIPPED) si leur table
n'existe pas encore.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone

from pyspark.sql import Row
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import get_spark

RESULT_SCHEMA = StructType(
    [
        StructField("check_name", StringType()),
        StructField("dataset", StringType()),
        StructField("layer", StringType()),
        StructField("description", StringType()),
        StructField("metric", DoubleType()),
        StructField("operator", StringType()),
        StructField("threshold", DoubleType()),
        StructField("passed", BooleanType()),
        StructField("status", StringType()),
        StructField("severity", StringType()),
        StructField("checked_at", TimestampType()),
        StructField("error", StringType()),
    ]
)

OPS = {
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Contrôles qualité Spark SQL")
    parser.add_argument("--rules-path", default="/opt/governance/quality_rules.json")
    parser.add_argument(
        "--output-path", default="s3a://lakehouse/governance/quality_results"
    )
    args = parser.parse_args()

    with open(args.rules_path, encoding="utf-8") as handle:
        rules = json.load(handle)["rules"]

    spark = get_spark("data_quality")
    spark.sparkContext.setLogLevel("WARN")
    rows = []
    run_checked_at = datetime.now(timezone.utc)
    for rule in rules:
        error = None
        metric = None
        try:
            result = spark.sql(rule["sql"]).collect()[0]
            metric = float(result["value"])
            passed = bool(OPS[rule["operator"]](metric, float(rule["threshold"])))
            status = "PASS" if passed else "FAIL"
        except Exception as exc:  # table absente, SQL invalide, etc.
            error = str(exc).splitlines()[0][:500]
            if rule.get("optional", False):
                passed = None
                status = "SKIPPED"
            else:
                passed = False
                status = "FAIL"
        rows.append(
            Row(
                check_name=rule["name"],
                dataset=rule["dataset"],
                layer=rule.get("layer"),
                description=rule.get("description"),
                metric=metric,
                operator=rule["operator"],
                threshold=float(rule["threshold"]),
                passed=passed,
                status=status,
                severity=rule.get("severity", "warning"),
                checked_at=run_checked_at,
                error=error,
            )
        )
        print(f"{status:7} {rule['name']:35} metric={metric}")

    out = spark.createDataFrame(rows, schema=RESULT_SCHEMA)
    out.write.format("delta").mode("append").save(args.output_path)

    failed_critical = [r for r in rows if r.status == "FAIL" and r.severity == "critical"]
    summary = {
        "total": len(rows),
        "pass": sum(1 for r in rows if r.status == "PASS"),
        "fail": sum(1 for r in rows if r.status == "FAIL"),
        "skipped": sum(1 for r in rows if r.status == "SKIPPED"),
        "failed_critical": len(failed_critical),
    }
    print("Résumé qualité :", summary)
    if failed_critical:
        raise SystemExit(1)
    spark.stop()


if __name__ == "__main__":
    main()
