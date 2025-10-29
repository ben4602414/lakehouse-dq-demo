from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from contextlib import contextmanager
import os

def get_spark(app_name: str = "lakehouse_pipeline", shuffle_partitions: int = 4):
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Delta 基本設定
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # 寫入動態覆寫分區（用於 backfill）
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # 小型本機練習：把 shuffle partitions 調小
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # Spark History記錄在本地端
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:///C:/Users/Ben/Documents/Ben/Coding/DE_Practice/member_purchase_analysis/spark-events")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

@contextmanager
def job_group(spark: SparkSession, group_id: str, description: str):
    """
    在 Spark UI 的 Jobs / Stages 顯示自訂群組與描述。
    - group_id：你自訂的識別字串（可用 pipeline:step 形式）
    - description：清楚描述這批 Job 在做什麼
    """
    sc = spark.sparkContext
    run_id = os.getenv("RUN_ID", "unknown_run")  # 從環境變數或 pipeline 傳入
    job_name = f"{run_id}:{group_id}"
    
    # 設定 Job 群組與描述
    sc.setJobGroup(job_name, description)
    sc.setJobDescription(description)
    try:
        yield
    finally:
        # 清除，避免影響後續其他步驟
        sc.setJobGroup(None, None)
        sc.setJobDescription(None)