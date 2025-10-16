# src/pipeline.py
import argparse
from datetime import datetime
from pyspark.sql.functions import (
    col, to_timestamp, to_date, lit, when, regexp_replace, sum as Fsum,
    countDistinct, round as Fround, max as Fmax
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, IntegerType, DoubleType
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col
from delta.tables import DeltaTable
from .spark_session import get_spark

# === 共用參數 ===
RAW_BATCH_DIR = "data/raw/orders"
RAW_STREAM_DIR = "data/raw/orders_stream"

BRONZE_DIR = "data/bronze/orders"
SILVER_DIR = "data/silver/orders"
GOLD_DIR   = "data/gold/orders_metrics"

BRONZE_STREAM_CKPT = "checkpoints/bronze_orders_stream"

# 原始 schema（不含演化欄位）
BASE_SCHEMA_V2 = StructType([
    StructField("order_id",  StringType(), False),
    StructField("user_id",   StringType(), True),
    StructField("ts",        StringType(), False),  # 先讀字串，之後轉 timestamp
    StructField("item_id",   StringType(), True),
    StructField("category",  StringType(), True),
    StructField("qty",       StringType(), True),   # 先讀字串，之後轉 int
    StructField("price",     StringType(), True),   # 先讀字串，之後轉 double
    StructField("city",      StringType(), True),
    StructField("source",    StringType(), True),
    StructField("coupon_code", StringType(), True),
])

def read_raw_batch(spark):
    return (
        spark.read
        .option("header", True)
        .schema(BASE_SCHEMA_V2)  # 讀既有欄位；新欄位會在 mergeSchema 寫入時保留
        .csv(RAW_BATCH_DIR)
    )

def write_bronze_batch(df):
    # 轉 timestamp、衍生 dt 分區欄位
    bronze_df = (
        df.withColumn("ts", to_timestamp("ts"))
          .withColumn("dt", to_date(col("ts")))
    )

    # 寫 Delta，允許 schema 合併（支援之後 CSV 多出新欄位）
    (bronze_df
        .write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("dt")
        .save(BRONZE_DIR)
    )

def write_bronze_stream(spark):
    # 流式讀檔：一批一批吃進來（模擬線上流）
    stream_df = (
        spark.readStream
        .option("header", True)
        .schema(BASE_SCHEMA_V2)
        .csv(RAW_STREAM_DIR)
        .withColumn("ts", to_timestamp("ts"))
        .withColumn("dt", to_date(col("ts")))
    )

    # 每批 append 到 Bronze，並分區
    query = (
        stream_df.writeStream
        .format("delta")
        .option("checkpointLocation", BRONZE_STREAM_CKPT)
        .option("mergeSchema", "true")
        .partitionBy("dt")
        .outputMode("append")
        .trigger(processingTime="5 seconds")  # 每 5 秒處理一次
        .start(BRONZE_DIR)
    )
    query.awaitTermination()

def bronze_to_silver(spark, dt_start=None, dt_end=None):
    # 只處理指定日期區間（若提供），否則全掃
    bronze = spark.read.format("delta").load(BRONZE_DIR)
    if dt_start and dt_end:
        bronze = bronze.where((col("dt") >= lit(dt_start)) & (col("dt") <= lit(dt_end)))
    elif dt_start or dt_end:
        # 只給一邊時直接擋下，避免誤寫
        raise ValueError("請同時提供 dt_start 與 dt_end，或兩者皆不提供。")
    
    # 清洗與型別轉換
    cleaned = (
        bronze
        .withColumn("qty",  col("qty").cast(IntegerType()))
        .withColumn("price", col("price").cast(DoubleType()))
        .withColumn("category", when(col("category").isNull() | (col("category") == ""), lit("UNKNOWN")).otherwise(col("category")))
        .withColumn("city",     when(col("city").isNull() | (col("city") == ""), lit("UNKNOWN")).otherwise(col("city")))
        .withColumn("source",   when(col("source").isNull() | (col("source") == ""), lit("UNKNOWN")).otherwise(col("source")))
        .withColumn("qty",  when(col("qty").isNull() | (col("qty") < 0), lit(0)).otherwise(col("qty")))
        .withColumn("price",when(col("price").isNull() | (col("price") < 0), lit(0.0)).otherwise(col("price")))
        .withColumn("coupon_code",when(col("coupon_code").isNull() | (col("coupon_code") == ""), lit(None)).otherwise(col("coupon_code")))
    )

    # 去重（同 (order_id, item_id, coupon_code) 以最新 ts 為準）
    w = Window.partitionBy("order_id", "item_id", "coupon_code") \
          .orderBy(col("ts").desc())

    deduped = (
        cleaned
        .withColumn("rn", row_number().over(w))
        .where(col("rn") == 1)
        .drop("rn")
    )

     # 寫入 Silver：動態覆寫（你在 get_spark() 已設 dynamic）
    writer = (
        deduped.write
        .format("delta")
        .option("mergeSchema","true")
        .mode("overwrite")      # dynamic 覆寫只覆蓋本次寫到的分區
        .partitionBy("dt")
    )

    if dt_start and dt_end:
        # 僅在 backfill 時才帶 replaceWhere
        writer = writer.option("replaceWhere", f"dt >= '{dt_start}' AND dt <= '{dt_end}'")

    writer.save(SILVER_DIR)

def silver_to_gold(spark, dt_start=None, dt_end=None):
    silver = spark.read.format("delta").load(SILVER_DIR)
    if dt_start and dt_end:
        silver = silver.where((col("dt") >= lit(dt_start)) & (col("dt") <= lit(dt_end)))

    metrics = (
        silver.groupBy("dt", "city", "category")
              .agg(
                  countDistinct("order_id").alias("total_orders"),
                  countDistinct("user_id").alias("unique_users"),
                  Fsum("qty").alias("total_qty"),
                  Fsum(col("qty") * col("price")).alias("revenue")
              )
              .withColumn("aov", Fround(col("revenue") / when(col("total_orders") == 0, lit(1)).otherwise(col("total_orders")), 2))
    )

    writer = (
        metrics.write
        .format("delta")
        .mode("overwrite" if dt_start and dt_end else "overwrite")
        .partitionBy("dt")
    )

    if dt_start and dt_end:
        # 僅在 backfill 時才帶 replaceWhere
        writer = writer.option("replaceWhere", f"dt >= '{dt_start}' AND dt <= '{dt_end}'")

    writer.save(GOLD_DIR)

def compact_small_files(spark, path: str, target_files: int = 1, partition_dt: str | None = None):
    """
    簡單壓實（compaction）：把很多小檔合成少數大檔。
    做法：讀進來 → coalesce/repartition → 覆寫該分區。
    """
    df = spark.read.format("delta").load(path)
    if partition_dt:
        df = df.where(col("dt") == lit(partition_dt))

    out = df.coalesce(target_files)  # 小規模本地練習用 coalesce 即可
    (out.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"dt = '{partition_dt}'" if partition_dt else None)
        .save(path))

def vacuum_old_files(spark, path: str, retention_hours: int = 168):
    DeltaTable.forPath(spark, path).vacuum(retention_hours)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True, choices=["bronze_batch", "bronze_stream", "silver", "gold", "backfill", "compact", "vacuum"])
    parser.add_argument("--dt_start", type=str, help="yyyy-MM-dd")
    parser.add_argument("--dt_end", type=str, help="yyyy-MM-dd")
    parser.add_argument("--path", type=str, help="for compact/vacuum")
    parser.add_argument("--partition_dt", type=str, help="for compact specific date")
    parser.add_argument("--target_files", type=int, default=1)
    args = parser.parse_args()

    spark = get_spark()

    if args.job == "bronze_batch":
        df = read_raw_batch(spark)
        write_bronze_batch(df)
        print("Bronze (batch) done.")

    elif args.job == "bronze_stream":
        print(f"Start streaming from {RAW_STREAM_DIR} into {BRONZE_DIR}")
        write_bronze_stream(spark)

    elif args.job == "silver":
        bronze_to_silver(spark, args.dt_start, args.dt_end)
        print("Silver done.")

    elif args.job == "gold":
        silver_to_gold(spark, args.dt_start, args.dt_end)
        print("Gold done.")

    elif args.job == "backfill":
        assert args.dt_start and args.dt_end, "backfill 需要指定 --dt_start 與 --dt_end"
        # 依區間從 Bronze → Silver → Gold
        bronze_to_silver(spark, args.dt_start, args.dt_end)
        silver_to_gold(spark, args.dt_start, args.dt_end)
        print(f"Backfill [{args.dt_start} ~ {args.dt_end}] done.")

    elif args.job == "compact":
        assert args.path, "--path 必填（bronze/silver/gold 對應路徑）"
        compact_small_files(spark, args.path, args.target_files, args.partition_dt)
        print("Compaction done.")

    elif args.job == "vacuum":
        assert args.path, "--path 必填（bronze/silver/gold 對應路徑）"
        vacuum_old_files(spark, args.path)
        print("Vacuum done.")

    spark.stop()

if __name__ == "__main__":
    main()
