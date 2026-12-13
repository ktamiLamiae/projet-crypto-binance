"""[Membre 2 / Jour 1] Upload du mock Silver local vers MinIO en Delta Lake.

Source  : /opt/mocks/silver_trades.parquet (bind mount ./mocks)
Cible   : s3a://lakehouse/mock/silver/trades (surchargeable via MOCK_SILVER_PATH)

Ce script ne fait aucune transformation métier : il sert uniquement à valider
la chaîne S3A + Delta dès le premier jour.
"""
from __future__ import annotations

import os

from common import get_spark

MOCK = os.getenv("MOCK_SILVER_FILE", "/opt/mocks/silver_trades.parquet")
TARGET = os.getenv("MOCK_SILVER_PATH", "s3a://lakehouse/mock/silver/trades")


def main() -> None:
    spark = get_spark("upload_silver_mock")
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(MOCK)
    print(f"Source locale : {MOCK}")
    print(f"Cible Delta   : {TARGET}")
    df.printSchema()

    n = df.count()
    if n == 0:
        raise RuntimeError("Mock vide : rien à uploader")
    print(f"Lignes lues   : {n:,}")

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(TARGET)
    )

    # Relecture : prouve que le Delta est lisible via S3A, pas seulement écrit.
    check = spark.read.format("delta").load(TARGET)
    n2 = check.count()
    if n2 != n:
        raise RuntimeError(f"Relecture incohérente : {n2} lignes au lieu de {n}")
    print(f"OK Delta écrit et relu : {n2:,} lignes")


if __name__ == "__main__":
    main()
