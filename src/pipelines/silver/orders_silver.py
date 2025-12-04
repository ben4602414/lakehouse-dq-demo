from pyspark.sql import functions as f
from delta.tables import DeltaTable
import os
from pathlib import Path
import json

from src.utils.logger import get_logger
from src.utils.run_id import generate_run_id
from src.utils.validate_table import validate_table
from src.utils.validate_schema import validate_schema
from src.utils.metrics_utils import metrics_dict_to_df
from src.spark_session import get_spark, job_group

# --------------------------------------------------------
# 1) 初始化 Logger
# --------------------------------------------------------
logger = get_logger(__name__, log_filename="silver_orders.log")

# --------------------------------------------------------
# 2) 初始化 Spark
# --------------------------------------------------------
pipeline_name = "silver_orders"
table_name = "fact_orders"
layer = "silver"

run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id

logger.info(f"Pipeline Start: {pipeline_name}, run_id={run_id}")

spark = get_spark(app_name="pipeline:silver:orders")
app_id = spark.sparkContext.applicationId
logger.info(f"Spark initialized | app_id={app_id}")

# --------------------------------------------------------
# 3) 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]

schema_path = root / "conf" / "schemas" / "silver" / "orders.json"
rules_path = root / "conf" / "rules" / "silver" / "orders.json"
#Spark路徑要改為string格式
bronze_dir = str(root / "data" / "bronze" / "orders")
silver_dir = str(root / "data" / "silver" / "fact_orders")
invalid_path = str(root / "data" / "silver" / "_quarantine" / "fact_orders")
metrics_dir = str(root / "data" / "silver" / "_dq_metrics" / "fact_orders")
schema_error_path = str(root / "data" / "silver_quarantine" / "fact_orders_schema_invalid")
# FK 參考表（dim_store, fact_users, dim_source）的路徑
dim_store_path    = root / "data" / "silver" / "dim_store"
fact_users_path = root / "data" / "silver" / "fact_users"
dim_source_path  = root / "data" / "silver" / "dim_source"

logger.info(
    f"Paths configured | schema_path={schema_path}, "
    f"rules_path={rules_path}, "
    f"bronze_dir={bronze_dir}, silver_dir={silver_dir}, "
    f"invalid_path={invalid_path}, metrics_dir={metrics_dir},"
    f"dim_store_path={dim_store_path}, fact_users_path={fact_users_path},"
    f"dim_source_path={dim_source_path}"
)

# --------------------------------------------------------
# 4) 讀 bronze（Parquet）
# --------------------------------------------------------
with job_group(spark, "read_bronze_orders", "Read bronze orders parquet"):
    bronze_df_all = spark.read.format("parquet").load(bronze_dir)
    logger.info(f"Bronze orders loaded")

# _ingested_dt欄位基本檢查
if "_ingested_dt" not in bronze_df_all.columns:
    raise ValueError("Missing required technical column: _ingested_dt. Please verify the Bronze data writing logic.")

# 型別檢查
dt_type = dict(bronze_df_all.dtypes)["_ingested_dt"]
if dt_type not in ("date", "string"):
    raise ValueError(f"Invalid data type for _ingested_dt column: expected 'date' or 'string', got '{dt_type}'.")

# NULL 檢查
null_dt_cnt = bronze_df_all.filter(f.col("_ingested_dt").isNull()).count()
if null_dt_cnt > 0:
    logger.warning(f"{null_dt_cnt} rows in Bronze orders contain NULL values in _ingested_dt column.")

# 取得最新日期（_ingested_dt）
latest_dt = (
    bronze_df_all
    .select(f.max("_ingested_dt").alias("latest_dt"))
    .collect()[0]["latest_dt"]
)

logger.info(f"Latest bronze _ingested_dt = {latest_dt}")

# 只讀最新 partition
bronze_df = bronze_df_all.filter(f.col("_ingested_dt") == latest_dt).drop("_ingested_dt") 
logger.info(f"Latest bronze orders | rows={bronze_df.count()}")

# --------------------------------------------------------
# 5) 讀取 schema 定義，執行 schema 驗證（不含 enum）
# --------------------------------------------------------
with open(schema_path, "r", encoding="utf-8") as f_schema:
    schema_def = json.load(f_schema)

with job_group(spark, "schema_validation_orders", "Validate schema for orders dimension"):
    schema_valid_df, schema_errors_df, schema_metrics = validate_schema(
        bronze_df,
        schema_def=schema_def,
        run_id=run_id,
    )

    logger.info(f"Schema validation metrics | {schema_metrics}")

    # 若有 schema 錯誤，可選擇先落地，再決定是否 fail
    if schema_metrics["schema_error_count"] > 0:
        schema_errors_df.write.mode("append").parquet(schema_error_path)
        logger.error(
            f"Schema validation failed for orders | "
            f"errors={schema_metrics['schema_error_count']} | "
            f"run_id={run_id}"
        )
        # 這裡採取『直接 fail』策略，你也可以改成不 raise
        raise ValueError(f"Schema validation failed for orders, run_id={run_id}")

# --------------------------------------------------------
# 6) 讀取維度規則（validate_dim）
# --------------------------------------------------------
with open(rules_path, "r", encoding="utf-8") as f_rules:
    rules = json.load(f_rules)

# --------------------------------------------------------
# 7) 讀取 FK 參考表（store / users / source）
# --------------------------------------------------------
with job_group(spark, "read_fk_dims_for_orders", "Read FK reference dims for orders"):
    dim_store_df = spark.read.format("delta").load(dim_store_path.as_posix())
    fact_users_df = spark.read.format("delta").load(fact_users_path.as_posix())
    dim_source_df = spark.read.format("delta").load(dim_source_path.as_posix())

    # 只保留 FK 需要的欄位
    dim_store_df    = dim_store_df.select("store_id").dropDuplicates()
    fact_users_df = fact_users_df.select("user_id").dropDuplicates()
    dim_source_df  = dim_source_df.select("source_id").dropDuplicates()

    # 🔑 key 一定要跟 rules["foreign_keys"][*]["ref"] 對得上
    fk_refs = {
        "store": dim_store_df,
        "users": fact_users_df,
        "source": dim_source_df,
    }

# --------------------------------------------------------
# 8) 跑 validate_table：資料品質檢查 / 分流
# --------------------------------------------------------
with job_group(spark, "dq_validate_fact_orders", "Validate dimension rules for orders"):
    valid_df, invalid_df, dq_metrics = validate_table(
        schema_valid_df,
        rules=rules,
        mappings={},
        keep_cols=[],    # 若 bronze 有其他你想保留的欄位
        run_id=run_id,
        fk_refs=fk_refs
    )

    logger.info(f"DQ metrics (orders fact) | {dq_metrics}")
    print("[dq metrics]", dq_metrics)

# --------------------------------------------------------
# 9) 不良品寫 quarantine
# --------------------------------------------------------
with job_group(spark, "write_orders_quarantine", "Write invalid orders records to quarantine"):
    invalid_df.write.format("delta").mode("append").save(invalid_path)
    logger.info(f"Invalid orders rows written to {invalid_path}")

# --------------------------------------------------------
# 10) 良品 upsert 到 silver 維度
# --------------------------------------------------------
with job_group(spark, "upsert_orders_silver", "Upsert valid orders dimension into silver layer"):
    src_df = valid_df
    if DeltaTable.isDeltaTable(spark, silver_dir):
        tgt = DeltaTable.forPath(spark, silver_dir)
        (
            tgt.alias("t")
            .merge(valid_df.alias("s"), "t.order_id = s.order_id")
            .whenMatchedUpdate(
                set={
                    "store_id": "s.store_id",
                    "user_id": "s.user_id",
                    "qty": "s.qty",
                    "total_amount": "s.total_amount",
                    "timestamp ": "s.timestamp ",
                    "source_id": "s.source_id",
                    "dt": "s.dt",
                    "_run_id": "s._run_id",
                    "updated_at": "current_timestamp()",
                }
            )
            .whenNotMatchedInsert(
                values={
                    "order_id": "s.order_id",
                    "store_id": "s.store_id",
                    "user_id": "s.user_id",
                    "qty": "s.qty",
                    "total_amount": "s.total_amount",
                    "timestamp ": "s.timestamp ",
                    "source_id": "s.source_id",
                    "dt": "s.dt",
                    "_run_id": "s._run_id",
                    "created_at": "current_timestamp()",
                    "updated_at": "current_timestamp()",
                }
            )
            .execute()
        )
        logger.info(f"Upserted orders dim into existing Delta table | path={silver_dir}")
    else:
        init_df = (
            src_df
            .withColumn("created_at", f.current_timestamp())
            .withColumn("updated_at", f.current_timestamp())
        )
        init_df.write.format("delta").mode("overwrite").save(silver_dir)
        logger.info(f"Created new orders dim Delta table | path={silver_dir}")

# --------------------------------------------------------
# 11) schema + dimension DQ metrics 寫入同一張 metrics 表
# --------------------------------------------------------
with job_group(spark, "write_orders_metrics", "Write schema & DQ metrics for orders"):
    schema_metrics_df = metrics_dict_to_df(
        spark,
        schema_metrics,
        table_name=table_name,
        layer=layer,
        validation_type="schema",
        pipeline_name=pipeline_name,
    )

    dq_metrics_df = metrics_dict_to_df(
        spark,
        dq_metrics,
        table_name=table_name,
        layer=layer,
        validation_type="dimension_dq",
        pipeline_name=pipeline_name,
    )

    all_metrics_df = schema_metrics_df.unionByName(dq_metrics_df, allowMissingColumns=True)

    # 以 Delta 方式存成一張長期累積的 metrics 表
    all_metrics_df.write.format("delta").mode("append").save(metrics_dir)
    logger.info(
        f"Metrics written | rows={all_metrics_df.count()}, "
        f"metrics_dir={metrics_dir}, run_id={run_id}"
    )

logger.info(f"Pipeline Finished: {pipeline_name}, run_id={run_id}")
