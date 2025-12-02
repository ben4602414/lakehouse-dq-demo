from pathlib import Path
import json
import os
from pyspark.sql.types import StructType, DecimalType
from pyspark.sql.functions import to_timestamp, to_date
from pyspark.sql import functions as f
from src.spark_session import get_spark, job_group
from src.utils.run_id import generate_run_id
from src.utils.logger import get_logger

# --------------------------------------------------------
# 1️⃣ 初始化 Logger
# --------------------------------------------------------
logger = get_logger(__name__, log_filename="bronze_coupon_redemptions.log")

# --------------------------------------------------------
# 2️⃣ 初始化 Spark
# --------------------------------------------------------
pipeline_name = "bronze_coupon_redemptions"
run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id

logger.info(f"Pipeline Start: {pipeline_name}, run_id={run_id}")

spark = get_spark(app_name="pipeline:bronze:coupon_redemptions")
app_id = spark.sparkContext.applicationId
logger.info(f"Spark initialized | app_id={app_id}")

# --------------------------------------------------------
# 3️⃣ 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]
schema_path = root / "conf" / "schemas" / "bronze" / "coupon_redemptions.json"
raw_dir = root / "data" / "raw" / "coupon_redemptions"
bronze_dir = root / "data" / "bronze" / "coupon_redemptions"
logger.info(f"Paths configured | schema_path={schema_path}, raw_dir={raw_dir}, bronze_dir={bronze_dir}")

# --------------------------------------------------------
# 4️⃣ 載入 Schema
# --------------------------------------------------------
try:
    with open(schema_path, "r", encoding="utf-8") as fp:
        schema_dict = json.load(fp)
    schema = StructType.fromJson(schema_dict)
    logger.info(f"Schema loaded successfully from {schema_path}")
except Exception as e:
    logger.exception(f"Failed to load schema: {e}")
    raise

# --------------------------------------------------------
# 5️⃣ 讀取 Raw CSV 並套用 Schema
# --------------------------------------------------------
with job_group(spark, "read_raw", "Read raw CSV with schema (coupon_redemptions)"):
    try:
        logger.info(f"Reading raw CSV from {raw_dir}")
        df = (
            spark.read
            .option("header", True)
            .schema(schema)
            .csv(str(raw_dir))
        )
        row_count = df.count()
        logger.info(f"Raw data loaded successfully with {row_count} rows")
    except Exception as e:
        logger.exception(f"Failed to read raw data: {e}")
        raise

# --------------------------------------------------------
# 6️⃣ 清理與轉換
# --------------------------------------------------------
with job_group(spark, "transform", "Cast redeemed_at→timestamp, derive dt, cast discount_amount→decimal"):
    try:
        logger.info("Transforming dataframe: casting redeemed_at → timestamp, adding dt and casting discount_amount → decimal")
        df = (
            df.withColumn("redeemed_at", to_timestamp("redeemed_at"))
              .withColumn("redeemed_dt", to_date("redeemed_at"))
              .withColumn(
                  "discount_amount",
                  df["discount_amount"].cast(DecimalType(10, 2))
              )
        )
        logger.info("Data transformation complete")
    except Exception as e:
        logger.exception(f"Transformation failed: {e}")
        raise

# --------------------------------------------------------
# 7️⃣ 新增metadata
# --------------------------------------------------------
current_ts = f.current_timestamp()
current_dt = f.current_date()

df = (
    df
    .withColumn("_run_id", f.lit(run_id))
    .withColumn("_ingested_at", current_ts)
    .withColumn("_ingested_dt", current_dt)
)

# --------------------------------------------------------
# 8️⃣ 寫入 Bronze 層（Delta 格式）
# --------------------------------------------------------
with job_group(spark, "write_delta", "Write Delta partitioned by _ingested_dt"):
    try:
        logger.info(f"Writing to Delta path: {bronze_dir}")
        (df.write
           .format("delta")
           .mode("append")
           .option("mergeSchema", "true")
           .partitionBy("_ingested_dt")
           .save(str(bronze_dir))
        )
        df.unpersist()
        logger.info(f"✅ Bronze layer written successfully to {bronze_dir}")
    except Exception as e:
        logger.exception(f"Failed to write to Bronze layer: {e}")
        raise

# --------------------------------------------------------
# ✅ 結束
# --------------------------------------------------------
logger.info(f"Pipeline finished successfully | run_id={run_id}, app_id={app_id}")
spark.stop()
logger.info("Spark session stopped")
