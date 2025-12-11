import os
import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as f
from pyspark.sql.types import DecimalType

from src.utils.logger import get_logger
from src.utils.run_id import generate_run_id
from src.utils.validate_schema import validate_schema
from src.utils.metrics_utils import metrics_dict_to_df
from src.utils.validate_gold_table import validate_gold_table
from src.spark_session import get_spark, job_group

# --------------------------------------------------------
# 1) 初始化 Logger
# --------------------------------------------------------
logger = get_logger(__name__, log_filename="gold_orders_transaction.log")

# --------------------------------------------------------
# 2) 基本設定
# --------------------------------------------------------
pipeline_name = "gold_orders_transaction"
table_name = "fact_orders_transaction_gold"
layer = "gold"

run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id

logger.info(f"Pipeline Start: {pipeline_name}, run_id={run_id}")

spark = get_spark(app_name="pipeline:gold:orders")
app_id = spark.sparkContext.applicationId
logger.info(f"Spark initialized | app_id={app_id}")

# --------------------------------------------------------
# 3) 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]

orders_silver_dir = str(root / "data" / "silver" / "fact_orders")
coupon_redemptions_silver_dir = str(root / "data" / "silver" / "fact_coupon_redemptions")

schema_path = str(root / "conf" / "schemas" / "gold" / "orders_transaction.json")
gold_orders_transaction_dir = str(root / "data" / "gold" / "fact_orders_transaction")
invalid_path = str(root / "data" / "gold" / "_quarantine" / "fact_orders_transaction")
metrics_dir = str(root / "data" / "gold" / "_dq_metrics" / "fact_orders_transaction")
schema_error_path = str(root / "data" / "gold_quarantine" / "fact_orders_transaction_schema_invalid")

rules_path = root / "conf" / "rules" / "gold" / "orders_transaction_gold.json"

logger.info(
    f"Paths configured | "
    f"orders_silver_dir={orders_silver_dir}, "
    f"coupon_redemptions_silver_dir={coupon_redemptions_silver_dir}, "
    f"gold_orders_transaction_dir={gold_orders_transaction_dir}, "
    f"invalid_path={invalid_path}, metrics_dir={metrics_dir}, "
    f"rules_path={rules_path}"
)

decimal_type = DecimalType(10, 2)

# --------------------------------------------------------
# 4) 讀取 Gold rules
# --------------------------------------------------------
with open(rules_path, "r", encoding="utf-8") as f_rules:
    gold_rules = json.load(f_rules)
logger.info(f"Gold rules loaded for orders_transaction: {gold_rules}")

# --------------------------------------------------------
# 5) 讀取 Silver 層資料
# --------------------------------------------------------
with job_group(spark, "read_silver_orders", "Read orders & coupon_redemptions from silver"):
    orders_df = spark.read.format("delta").load(orders_silver_dir)
    logger.info(f"Loaded orders_silver | rows={orders_df.count()}")

    coupon_df = spark.read.format("delta").load(coupon_redemptions_silver_dir)
    logger.info(f"Loaded coupon_redemptions_silver | rows={coupon_df.count()}")

# --------------------------------------------------------
# 6) 聚合 coupon_redemptions → total_discount_amount
# --------------------------------------------------------
with job_group(spark, "aggregate_coupons", "Aggregate coupons by order_id"):
    coupon_df = coupon_df.withColumn(
        "discount_amount",
        f.col("discount_amount").cast(decimal_type)
    )

    total_discount_df = (
        coupon_df
        .groupBy("order_id")
        .agg(
            f.sum("discount_amount").alias("total_discount_amount")
        )
    )

    logger.info("Aggregated total_discount_amount per order_id")

# --------------------------------------------------------
# 7) Join & final_amount 衍生
# --------------------------------------------------------
with job_group(spark, "join_and_derive", "Join orders with total_discount_amount & derive final_amount"):
    orders_df = orders_df.withColumn(
        "total_amount",
        f.col("total_amount").cast(decimal_type)
    )

    joined_df = (
        orders_df.alias("o")
        .join(
            total_discount_df.alias("c"),
            on="order_id",
            how="left"
        )
    )

    joined_df = joined_df.withColumn(
        "total_discount_amount_raw",
        f.col("total_discount_amount")
    )

    joined_df = joined_df.withColumn(
        "total_discount_amount",
        f.coalesce(
            f.col("total_discount_amount_raw").cast(decimal_type),
            f.lit(0).cast(decimal_type)
        )
    )

    joined_df = joined_df.withColumn(
        "final_amount",
        (
            f.col("total_amount") - f.col("total_discount_amount")
        ).cast(decimal_type)
    )

    logger.info("Finished join & final_amount derivation")

# --------------------------------------------------------
# 8) Gold DQ：validate_gold_table
# --------------------------------------------------------
with job_group(spark, "dq_validate_gold_orders_transaction", "Gold DQ for orders_transaction"):
    valid_df, invalid_df, dq_metrics = validate_gold_table(
        joined_df,
        rules=gold_rules,
        run_id=run_id,
    )

    logger.info(f"Gold DQ metrics (orders_transaction) | {dq_metrics}")

# --------------------------------------------------------
# 9) 不良品寫入 Gold _quarantine
# --------------------------------------------------------
with job_group(spark, "write_gold_quarantine", "Write invalid gold orders_transaction to quarantine"):
    invalid_cnt = invalid_df.count()
    if invalid_cnt > 0:
        invalid_df.write.format("delta").mode("append").save(invalid_path)
        logger.info(
            f"Invalid gold orders_transaction rows written to {invalid_path} | rows={invalid_cnt}"
        )
    else:
        logger.info("No invalid rows found for gold orders_transaction")

# --------------------------------------------------------
# 10) Critical DQ 判斷（決定要不要寫入 Gold table）
# --------------------------------------------------------
duplicate_order_count = 0.0
recon_diff = dq_metrics.get("recon_diff", 0.0)

for k, v in dq_metrics.items():
    if k.startswith("error_count:duplicate_pk:"):
        duplicate_order_count += v

if duplicate_order_count > 0:
    msg = f"Gold DQ Critical: duplicate_order_count={duplicate_order_count} > 0. Abort writing gold table."
    logger.error(msg)
    raise RuntimeError(msg)

if abs(recon_diff) > 1.0:
    msg = f"Gold DQ Critical: recon_diff={recon_diff} too large. Abort writing gold table."
    logger.error(msg)
    raise RuntimeError(msg)

# --------------------------------------------------------
# 11) DQ_metrics 寫入 Gold _dq_metrics
# --------------------------------------------------------
with job_group(spark, "write_gold_metrics", "Write gold DQ metrics for orders_transaction"):
    dq_metrics_df = metrics_dict_to_df(
        spark,
        dq_metrics,
        table_name=table_name,
        layer=layer,
        validation_type="gold_dq",
        pipeline_name=pipeline_name,
    )

    dq_metrics_df.write.format("delta").mode("append").save(metrics_dir)
    logger.info(
        f"Gold DQ metrics written | rows={dq_metrics_df.count()}, "
        f"metrics_dir={metrics_dir}, run_id={run_id}"
    )

# --------------------------------------------------------
# 12) 讀取 schema 定義，執行 schema 驗證（不含 enum）
# --------------------------------------------------------
with open(schema_path, "r", encoding="utf-8") as f_schema:
    schema_def = json.load(f_schema)

with job_group(spark, "schema_validation_orders", "Validate schema for orders_transaction"):
    schema_valid_df, schema_errors_df, schema_metrics = validate_schema(
        valid_df,
        schema_def=schema_def,
        run_id=run_id,
    )

    logger.info(f"Schema validation metrics | {schema_metrics}")

    # 若有 schema 錯誤，可選擇先落地，再決定是否 fail
    if schema_metrics["schema_error_count"] > 0:
        schema_errors_df.write.mode("append").parquet(schema_error_path)
        logger.error(
            f"Schema validation failed for orders_transaction | "
            f"errors={schema_metrics['schema_error_count']} | "
            f"run_id={run_id}"
        )
        # 這裡採取『直接 fail』策略，你也可以改成不 raise
        raise ValueError(f"Schema validation failed for orders_transaction, run_id={run_id}")

# --------------------------------------------------------
# 13) 良品 UPSERT Gold table
# --------------------------------------------------------
with job_group(spark, "write_gold_orders_transaction", "Write valid gold orders_transaction to Delta table"):
    if DeltaTable.isDeltaTable(spark, gold_orders_transaction_dir):
        tgt = DeltaTable.forPath(spark, gold_orders_transaction_dir)
        (
            tgt.alias("t")
            .merge(valid_df.alias("s"), "t.order_id = s.order_id")
            .whenMatchedUpdate(
                set={
                    "store_id": "s.store_id",
                    "user_id": "s.user_id",
                    "qty": "s.qty",
                    "total_amount": "s.total_amount",
                    "total_discount_amount": "s.total_discount_amount",
                    "final_amount": "s.final_amount",
                    "ts": "s.ts",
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
                    "total_discount_amount": "s.total_discount_amount",
                    "final_amount": "s.final_amount",
                    "ts": "s.ts",
                    "source_id": "s.source_id",
                    "dt": "s.dt",
                    "_run_id": "s._run_id",
                    "created_at": "s.created_at",
                    "updated_at": "s.updated_at",
                }
            )
            .execute()
        )
        logger.info(f"Upserted orders_transaction fact into existing Delta table | path={gold_orders_transaction_dir}")
    else:
        logger.info(f"Creating new gold orders_transaction table | path={gold_orders_transaction_dir}")
        (
            valid_df
            .write
            .format("delta")
            .mode("overwrite")
            .save(gold_orders_transaction_dir)
        )

logger.info(f"Pipeline Finished: {pipeline_name}, run_id={run_id}")
