"""[Membre 1] Bronze -> Silver : nettoyage, déduplication, typage.
Les validations Great Expectations s'appliquent AVANT l'écriture Silver.
"""
from pyspark.sql import functions as F

from common import BRONZE, SILVER, get_spark


def main():
    spark = get_spark("bronze_to_silver")
    bronze = spark.read.format("delta").load(BRONZE)

    # Champs bruts Binance trade : t=trade_id, s=symbol, p=price, q=qty, T=trade time (ms), m=buyer is maker
    silver = (
        bronze
        .select(
            F.col("t").cast("long").alias("trade_id"),
            F.col("s").alias("symbol"),
            F.col("p").cast("double").alias("price"),
            F.col("q").cast("double").alias("quantity"),
            (F.col("T") / 1000).cast("timestamp").alias("trade_time"),
            F.col("m").cast("boolean").alias("is_buyer_maker"),
            F.col("ingestion_ts"),
            F.col("source"),
        )
        .withColumn("quote_qty", F.col("price") * F.col("quantity"))
        .filter((F.col("price") > 0) & (F.col("quantity") > 0))
        .dropDuplicates(["symbol", "trade_id"])
    )

    # TODO (Membre 1) : appeler la suite Great Expectations ici, rejeter/mettre en quarantaine les lignes invalides
    silver.write.format("delta").mode("overwrite").save(SILVER)


if __name__ == "__main__":
    main()
