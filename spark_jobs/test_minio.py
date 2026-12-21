import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("test_minio_s3a")
    .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT"))
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)

path = "s3a://models/test_s3a"

df = spark.createDataFrame([(1, "connexion MinIO réussie")], ["id", "message"])
df.write.mode("overwrite").parquet(path)

result = spark.read.parquet(path)
result.show(truncate=False)

spark.stop()
