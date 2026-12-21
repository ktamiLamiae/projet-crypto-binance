"""[Membre 2] Upload du mock depth local vers MinIO en Delta.

Source : /opt/mocks/silver_depth.parquet
Cible  : s3a://lakehouse/mock/silver/depth (surchargeable via MOCK_DEPTH_PATH)
"""
from __future__ import annotations

import os

from common import get_spark

MOCK = os.getenv("MOCK_DEPTH_FILE", "/opt/mocks/silver_depth.parquet")
TARGET = os.getenv("MOCK_DEPTH_PATH", "s3a://lakehouse/mock/silver/depth")


def main() -> None:
    spark = get_spark("upload_depth_mock")
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(MOCK)
    n = df.count()
    if n == 0:
        raise RuntimeError("Mock depth vide")
    print(f"Source locale : {MOCK}")
    print(f"Cible Delta   : {TARGET}")
    print(f"Lignes lues   : {n:,}")
    df.printSchema()

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(TARGET)
    )

    n2 = spark.read.format("delta").load(TARGET).count()
    if n2 != n:
        raise RuntimeError(f"Relecture incohérente : {n2} au lieu de {n}")
    print(f"OK Delta depth écrit et relu : {n2:,} lignes")


if __name__ == "__main__":
    main()
