from pyspark.sql import functions as F
import sys
sys.path.insert(0, "/opt/spark_jobs")
from common import get_spark
from build_features_v2 import FEATURE_COLUMNS

spark = get_spark("export_v2_features")
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load("s3a://lakehouse/gold/ml_features_real_v2_1m")
cols = ["symbol", "window_start", "close_price", "target_return_5m", "label_up_next", *FEATURE_COLUMNS]
out = df.select(*cols).orderBy("symbol", "window_start").coalesce(4)
out.write.mode("overwrite").parquet("/opt/data/features_v2_export.parquet")
print("wrote", out.count(), "rows", len(cols), "cols")
spark.stop()
