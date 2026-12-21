"""Publie le catalogue de métadonnées et le lignage dans Delta Lake.

Lit `governance/catalog.json` et `governance/lineage.json`, les aplatit en
tables Delta interrogeables (Superset, OpenMetadata, audit) :
  - s3a://lakehouse/governance/catalog
  - s3a://lakehouse/governance/lineage
"""
from __future__ import annotations

import argparse
import json

from pyspark.sql import Row
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from common import get_spark

CATALOG_SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("name", StringType()),
        StructField("layer", StringType()),
        StructField("owner", StringType()),
        StructField("description", StringType()),
        StructField("format", StringType()),
        StructField("location", StringType()),
        StructField("classification", StringType()),
        StructField("contains_pii", BooleanType()),
        StructField("retention_days", IntegerType()),
        StructField("partitioned_by", ArrayType(StringType())),
        StructField("upstream", ArrayType(StringType())),
        StructField("downstream", ArrayType(StringType())),
        StructField("quality_checks", ArrayType(StringType())),
        StructField("catalog_version", StringType()),
        StructField("updated_at", StringType()),
    ]
)

LINEAGE_SCHEMA = StructType(
    [
        StructField("source", StringType()),
        StructField("target", StringType()),
        StructField("transformation", StringType()),
        StructField("owner", StringType()),
        StructField("lineage_version", StringType()),
        StructField("generated_at", StringType()),
    ]
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Publier catalogue + lignage")
    parser.add_argument("--catalog-path", default="/opt/governance/catalog.json")
    parser.add_argument("--lineage-path", default="/opt/governance/lineage.json")
    parser.add_argument(
        "--catalog-output", default="s3a://lakehouse/governance/catalog"
    )
    parser.add_argument(
        "--lineage-output", default="s3a://lakehouse/governance/lineage"
    )
    args = parser.parse_args()

    with open(args.catalog_path, encoding="utf-8") as handle:
        catalog = json.load(handle)
    with open(args.lineage_path, encoding="utf-8") as handle:
        lineage = json.load(handle)

    spark = get_spark("publish_governance_catalog")
    spark.sparkContext.setLogLevel("WARN")

    catalog_rows = [
        Row(
            id=item["id"],
            name=item.get("name"),
            layer=item.get("layer"),
            owner=item.get("owner"),
            description=item.get("description"),
            format=item.get("format"),
            location=item.get("location"),
            classification=item.get("classification"),
            contains_pii=item.get("contains_pii", False),
            retention_days=item.get("retention_days"),
            partitioned_by=item.get("partitioned_by", []),
            upstream=item.get("upstream", []),
            downstream=item.get("downstream", []),
            quality_checks=item.get("quality_checks", []),
            catalog_version=catalog.get("catalog_version"),
            updated_at=catalog.get("updated_at"),
        )
        for item in catalog["datasets"]
    ]
    catalog_df = spark.createDataFrame(catalog_rows, schema=CATALOG_SCHEMA)
    catalog_df.write.format("delta").mode("overwrite").save(args.catalog_output)

    lineage_rows = [
        Row(
            source=edge["source"],
            target=edge["target"],
            transformation=edge.get("transformation"),
            owner=edge.get("owner"),
            lineage_version=lineage.get("lineage_version"),
            generated_at=lineage.get("generated_at"),
        )
        for edge in lineage["edges"]
    ]
    lineage_df = spark.createDataFrame(lineage_rows, schema=LINEAGE_SCHEMA)
    lineage_df.write.format("delta").mode("overwrite").save(args.lineage_output)

    print(f"OK catalogue : {len(catalog_rows)} datasets -> {args.catalog_output}")
    print(f"OK lignage   : {len(lineage_rows)} edges -> {args.lineage_output}")
    spark.stop()


if __name__ == "__main__":
    main()
