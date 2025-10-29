from pathlib import Path
import json
from pyspark.sql.types import StructType
from pyspark.sql.functions import to_timestamp, to_date
from src.spark_session import get_spark, job_group    # ✅ 引用共用 SparkSession
from src.utils.run_id import generate_run_id
import os

# --------------------------------------------------------
# 1️⃣ 初始化 Spark
# --------------------------------------------------------
pipeline_name = "bronze_orders"
run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id  # ✅ 設定全域環境變數供 job_group 使用

spark = get_spark(app_name="pipeline:bronze:orders")
app_id = spark.sparkContext.applicationId
print(f"[INFO]Spark app_id={app_id}, run_id={run_id}")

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
with job_group(spark, "read_raw", "Read raw CSV with schema (orders)"):
    df = (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(str(raw_dir))
    )

# --------------------------------------------------------
# 5️⃣ 清理與轉換
# --------------------------------------------------------
with job_group(spark, "transform", "Cast ts→timestamp, derive dt"):
    df = (
        df.withColumn("ts", to_timestamp("ts"))
          .withColumn("dt", to_date("ts"))
    )

# --------------------------------------------------------
# 6️⃣ 寫入 Bronze 層（Delta 格式）
# --------------------------------------------------------
with job_group(spark, "write_delta", "Write Delta partitioned by dt"):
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
