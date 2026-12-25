from common import get_spark, SILVER, QUARANTINE_PATH

spark = get_spark("check_silver")
spark.sparkContext.setLogLevel("ERROR")

for name, path in [
    ("SILVER", SILVER),
    ("QUARANTINE", QUARANTINE_PATH),
]:
    print(f"\n===== {name} =====")
    try:
        df = spark.read.format("delta").load(path)
        df = spark.read.format("delta").load(QUARANTINE_PATH)
        df.filter(df["trade_id"] == 999999999).show(truncate=False)
        print("Nombre de lignes :", df.count())
        df.show(5, truncate=False)
    except Exception as e:
        print("Non disponible :", str(e)[:300])

spark.stop()