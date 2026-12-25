from common import get_spark, BRONZE

spark = get_spark("check_bronze")

try:
    df = spark.read.format("delta").load(BRONZE)
    print("=== BRONZE SCHEMA ===")
    df.printSchema()

    print("=== BRONZE COUNT ===")
    print(df.count())

    print("=== BRONZE SAMPLE ===")
    df.show(5, truncate=False)
finally:
    spark.stop()