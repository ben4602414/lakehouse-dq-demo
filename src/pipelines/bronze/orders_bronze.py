from pathlib import Path
import json
from pyspark.sql.types import StructType
from pyspark.sql.functions import to_timestamp, to_date
from src.spark_session import get_spark, job_group    # ✅ 引用共用 SparkSession

# --------------------------------------------------------
# 1️⃣ 初始化 Spark
# --------------------------------------------------------
spark = get_spark(app_name="pipeline:bronze:orders")

# --------------------------------------------------------
# 2️⃣ 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]  # 指到 lakehouse_demo 根目錄
schema_path = root / "conf" / "schemas" / "bronze" / "orders.json"
raw_dir = root / "data" / "raw" / "orders"
bronze_dir = root / "data" / "bronze" / "orders"

# --------------------------------------------------------
# 3️⃣ 載入 Schema
# --------------------------------------------------------
with open(schema_path, "r", encoding="utf-8") as f:
    schema_dict = json.load(f)
schema = StructType.fromJson(schema_dict)

# --------------------------------------------------------
# 4️⃣ 讀取 Raw CSV 並套用 Schema
# --------------------------------------------------------
with job_group(spark, "bronze:orders:read_raw", "Read raw CSV with schema (orders)"):
    df = (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(str(raw_dir))
    )
    df = df.cache()
    _ = df.count()
# --------------------------------------------------------
# 5️⃣ 清理與轉換
# --------------------------------------------------------
with job_group(spark, "bronze:orders:transform", "Cast ts→timestamp, derive dt"):
    df = (
        df.withColumn("ts", to_timestamp("ts"))
          .withColumn("dt", to_date("ts"))
    )
    df = df.cache()
    _ = df.count()

# --------------------------------------------------------
# 6️⃣ 寫入 Bronze 層（Delta 格式）
# --------------------------------------------------------
with job_group(spark, "bronze:orders:write_delta", "Write Delta partitioned by dt"):
    (df.write
       .format("delta")
       .mode("append")
       .option("mergeSchema", "true")
       .partitionBy("dt")
       .save(str(bronze_dir))
    )
    df.unpersist()

print(f"✅ Bronze 層寫入完成：{bronze_dir}")
spark.stop()
