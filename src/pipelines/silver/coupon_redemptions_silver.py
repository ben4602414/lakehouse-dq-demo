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
logger = get_logger(__name__, log_filename="silver_coupon_redemptions.log")

# --------------------------------------------------------
# 2) 初始化 Spark
# --------------------------------------------------------
pipeline_name = "silver_coupon_redemptions"
table_name = "fact_coupon_redemptions"
layer = "silver"

run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id

logger.info(f"Pipeline Start: {pipeline_name}, run_id={run_id}")

spark = get_spark(app_name="pipeline:silver:coupon_redemptions")
app_id = spark.sparkContext.applicationId
logger.info(f"Spark initialized | app_id={app_id}")

# --------------------------------------------------------
# 3) 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]

schema_path = root / "conf" / "schemas" / "silver" / "coupon_redemptions.json"
rules_path = root / "conf" / "rules" / "silver" / "coupon_redemptions.json"
#Spark路徑要改為string格式
bronze_dir = str(root / "data" / "bronze" / "coupon_redemptions")
silver_dir = str(root / "data" / "silver" / "fact_coupon_redemptions")
invalid_path = str(root / "data" / "silver" / "_quarantine" / "fact_coupon_redemptions")
metrics_dir = str(root / "data" / "silver" / "_dq_metrics" / "fact_coupon_redemptions")
schema_error_path = str(root / "data" / "silver_quarantine" / "fact_coupon_redemptions_schema_invalid")
# FK 參考表（fact_coupons, fact_orders, fact_users）的路徑
fact_coupons_path = root / "data" / "silver" / "fact_coupons"
fact_orders_path = root / "data" / "silver" / "fact_orders"
fact_users_path = root / "data" / "silver" / "fact_users"


logger.info(
    f"Paths configured | schema_path={schema_path}, "
    f"rules_path={rules_path}, "
    f"bronze_dir={bronze_dir}, silver_dir={silver_dir}, "
    f"invalid_path={invalid_path}, metrics_dir={metrics_dir},"
    f"fact_coupons_path={fact_coupons_path}, fact_orders_path={fact_orders_path},"
    f"fact_users_path={fact_users_path}"
)

# --------------------------------------------------------
# 4) 讀 bronze（Parquet）
# --------------------------------------------------------
with job_group(spark, "read_bronze_coupon_redemptions", "Read bronze coupon_redemptions parquet"):
    bronze_df_all = spark.read.format("parquet").load(bronze_dir)
    logger.info(f"Bronze coupon_redemptions loaded")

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
    logger.warning(f"{null_dt_cnt} rows in Bronze coupon_redemptions contain NULL values in _ingested_dt column.")

# 取得最新日期（_ingested_dt）
latest_dt = (
    bronze_df_all
    .select(f.max("_ingested_dt").alias("latest_dt"))
    .collect()[0]["latest_dt"]
)

logger.info(f"Latest bronze _ingested_dt = {latest_dt}")

# 只讀最新 partition
bronze_df = bronze_df_all.filter(f.col("_ingested_dt") == latest_dt).drop("_ingested_dt") 
logger.info(f"Latest bronze coupon_redemptions | rows={bronze_df.count()}")

# --------------------------------------------------------
# 5) 讀取 schema 定義，執行 schema 驗證（不含 enum）
# --------------------------------------------------------
with open(schema_path, "r", encoding="utf-8") as f_schema:
    schema_def = json.load(f_schema)

with job_group(spark, "schema_validation_coupon_redemptions", "Validate schema for coupon_redemptions dimension"):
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
            f"Schema validation failed for coupon_redemptions | "
            f"errors={schema_metrics['schema_error_count']} | "
            f"run_id={run_id}"
        )
        # 這裡採取『直接 fail』策略，你也可以改成不 raise
        raise ValueError(f"Schema validation failed for coupon_redemptions, run_id={run_id}")

# --------------------------------------------------------
# 6) 讀取維度規則（validate_dim）
# --------------------------------------------------------
with open(rules_path, "r", encoding="utf-8") as f_rules:
    rules = json.load(f_rules)

# --------------------------------------------------------
# 7) 讀取 FK 參考表（coupons / orders / users）
# --------------------------------------------------------
with job_group(spark, "read_fk_dims_for_coupon_redemptions", "Read FK reference dims for coupon_redemptions"):
    fact_coupons_df = spark.read.format("delta").load(fact_coupons_path.as_posix())
    fact_orders_df = spark.read.format("delta").load(fact_orders_path.as_posix())
    fact_users_df = spark.read.format("delta").load(fact_users_path.as_posix())

    # 只保留 FK 需要的欄位
    fact_coupons_df    = fact_coupons_df.select("coupon_id").dropDuplicates()
    fact_orders_df  = fact_orders_df.select("order_id").dropDuplicates()
    fact_users_df = fact_users_df.select("user_id").dropDuplicates()

    # 🔑 key 一定要跟 rules["foreign_keys"][*]["ref"] 對得上
    fk_refs = {
        "coupons": fact_coupons_df,
        "orders": fact_orders_df,
        "users": fact_users_df,
    }

# --------------------------------------------------------
# 8) 跑 validate_table：資料品質檢查 / 分流
# --------------------------------------------------------
with job_group(spark, "dq_validate_fact_coupon_redemptions", "Validate dimension rules for coupon_redemptions"):
    valid_df, invalid_df, dq_metrics = validate_table(
        schema_valid_df,
        rules=rules,
        mappings={},
        keep_cols=[],    # 若 bronze 有其他你想保留的欄位
        run_id=run_id,
        fk_refs=fk_refs
    )

    logger.info(f"DQ metrics (coupon_redemptions fact) | {dq_metrics}")
    print("[dq metrics]", dq_metrics)

# --------------------------------------------------------
# 9) 不良品寫 quarantine
# --------------------------------------------------------
with job_group(spark, "write_coupon_redemptions_quarantine", "Write invalid coupon_redemptions records to quarantine"):
    invalid_df.write.format("delta").mode("append").save(invalid_path)
    logger.info(f"Invalid coupon_redemptions rows written to {invalid_path}")

# --------------------------------------------------------
# 10) 良品 upsert 到 silver 維度
# --------------------------------------------------------
with job_group(spark, "upsert_coupon_redemptions_silver", "Upsert valid coupon_redemptions dimension into silver layer"):
    src_df = valid_df
    if DeltaTable.isDeltaTable(spark, silver_dir):
        tgt = DeltaTable.forPath(spark, silver_dir)
        (
            tgt.alias("t")
            .merge(valid_df.alias("s"), "t.redemption_id = s.redemption_id")
            .whenMatchedUpdate(
                set={
                    "coupon_id": "s.coupon_id",
                    "order_id": "s.order_id",
                    "user_id": "s.user_id",
                    "redeemed_at": "s.redeemed_at",
                    "discount_amount": "s.discount_amount",
                    "redeemed_dt": "s.redeemed_dt",
                    "_run_id": "s._run_id",
                    "updated_at": "current_timestamp()",
                }
            )
            .whenNotMatchedInsert(
                values={
                    "redemption_id": "s.redemption_id",
                    "coupon_id": "s.coupon_id",
                    "order_id": "s.order_id",
                    "user_id": "s.user_id",
                    "redeemed_at": "s.redeemed_at",
                    "discount_amount": "s.discount_amount",
                    "redeemed_dt": "s.redeemed_dt",
                    "_run_id": "s._run_id",
                    "created_at": "current_timestamp()",
                    "updated_at": "current_timestamp()",
                }
            )
            .execute()
        )
        logger.info(f"Upserted coupon_redemptions dim into existing Delta table | path={silver_dir}")
    else:
        init_df = (
            src_df
            .withColumn("created_at", f.current_timestamp())
            .withColumn("updated_at", f.current_timestamp())
        )
        init_df.write.format("delta").mode("overwrite").save(silver_dir)
        logger.info(f"Created new coupon_redemptions dim Delta table | path={silver_dir}")

# --------------------------------------------------------
# 11) schema + dimension DQ metrics 寫入同一張 metrics 表
# --------------------------------------------------------
with job_group(spark, "write_coupon_redemptions_metrics", "Write schema & DQ metrics for coupon_redemptions"):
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
