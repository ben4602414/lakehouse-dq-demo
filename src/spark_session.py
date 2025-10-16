from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

def get_spark(app_name: str = "lakehouse_demo", shuffle_partitions: int = 4):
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
        .config("spark.eventLog.dir", "file:///C:/Users/Ben/Documents/Ben/Coding/DE_Practice/lakehouse/spark-events")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
