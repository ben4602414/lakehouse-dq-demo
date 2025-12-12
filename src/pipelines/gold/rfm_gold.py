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
logger = get_logger(__name__, log_filename="gold_rfm.log")

# --------------------------------------------------------
# 2) 基本設定
# --------------------------------------------------------
pipeline_name = "gold_rfm"
table_name = "fact_rfm_gold"
layer = "gold"

run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id

logger.info(f"Pipeline Start: {pipeline_name}, run_id={run_id}")

spark = get_spark(app_name="pipeline:gold:rfm")
app_id = spark.sparkContext.applicationId
logger.info(f"Spark initialized | app_id={app_id}")

decimal_type = DecimalType(10, 2)

# --------------------------------------------------------
# 3) 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]

orders_transaction_gold_dir = str(root / "data" / "gold" / "fact_orders_transaction")
rfm_schema_path = str(root / "conf" / "schemas" / "gold" / "rfm.json")
rfm_gold_dir = str(root / "data" / "gold" / "fact_rfm")

invalid_path = str(root / "data" / "gold" / "_quarantine" / "fact_rfm")
metrics_dir = str(root / "data" / "gold" / "_dq_metrics" / "fact_rfm")
schema_error_path = str(root / "data" / "gold_quarantine" / "fact_rfm_schema_invalid")

rules_path = root / "conf" / "rules" / "gold" / "rfm_gold.json"

logger.info(
    f"Paths configured | "
    f"orders_transaction_gold_dir={orders_transaction_gold_dir}, "
    f"rfm_gold_dir={rfm_gold_dir}, "
    f"invalid_path={invalid_path}, metrics_dir={metrics_dir}, "
    f"rules_path={rules_path}, schema_path={rfm_schema_path}"
)

# --------------------------------------------------------
# 4) 讀取 RFM rules
# --------------------------------------------------------
with open(rules_path, "r", encoding="utf-8") as f_rules:
    gold_rules = json.load(f_rules)
logger.info(f"Gold rules loaded for RFM: {gold_rules}")

# --------------------------------------------------------
# 5) 讀取 Gold orders_transaction 資料
# --------------------------------------------------------
with job_group(spark, "read_gold_orders_transaction", "Read fact_orders_transaction from gold"):
    orders_df = spark.read.format("delta").load(orders_transaction_gold_dir)
    logger.info(f"Loaded fact_orders_transaction_gold | rows={orders_df.count()}")

# 僅保留 RFM 需要的欄位 & 基本過濾
rfm_source_df = (
    orders_df
    .select(
        "user_id",
        "store_id",
        "order_id",
        "dt",                     # 購買日期
        "total_amount",
        "final_amount",
        "total_discount_amount"
    )
    .filter(
        f.col("user_id").isNotNull()
        & f.col("store_id").isNotNull()
        & f.col("order_id").isNotNull()
        & f.col("dt").isNotNull()
        & f.col("final_amount").isNotNull()
    )
)

logger.info(f"RFM source df prepared | rows={rfm_source_df.count()}")

# --------------------------------------------------------
# 6) 聚合成 user_id + store_id 粒度的 RFM 基礎欄位
# --------------------------------------------------------
with job_group(spark, "aggregate_rfm_base", "Aggregate RFM base metrics by user_id, store_id"):
    # 確保金額欄位為 DecimalType
    rfm_source_df = (
        rfm_source_df
        .withColumn("total_amount", f.col("total_amount").cast(decimal_type))
        .withColumn("final_amount", f.col("final_amount").cast(decimal_type))
        .withColumn("total_discount_amount", f.col("total_discount_amount").cast(decimal_type))
    )

    base_df = (
        rfm_source_df
        .groupBy("user_id", "store_id")
        .agg(
            f.min("dt").alias("first_purchase_date"),
            f.max("dt").alias("last_purchase_date"),
            f.countDistinct("order_id").alias("frequency"),
            f.sum("total_amount").alias("total_amount_sum"),
            f.sum("final_amount").alias("final_amount_sum"),
            f.sum("total_discount_amount").alias("discount_sum"),
        )
    )

    # recency：以當天為基準（你也可以改成 max(dt) 當 snapshot）
    base_df = base_df.withColumn(
        "recency",
        f.datediff(f.current_date(), f.col("last_purchase_date"))
    )

    # monetary：使用 final_amount_sum
    base_df = base_df.withColumn(
        "monetary",
        f.col("final_amount_sum").cast(decimal_type)
    )

    # cast frequency 為 int
    base_df = base_df.withColumn("frequency", f.col("frequency").cast("int"))

    # 金額欄位 cast 成 Decimal(10, 2)
    base_df = (
        base_df
        .withColumn("total_amount_sum", f.col("total_amount_sum").cast(decimal_type))
        .withColumn("final_amount_sum", f.col("final_amount_sum").cast(decimal_type))
        .withColumn("discount_sum", f.col("discount_sum").cast(decimal_type))
    )

    logger.info("Base RFM aggregated for user_id + store_id")

# --------------------------------------------------------
# 7) 產生 R/F/M Score 與 rfm_segment
# --------------------------------------------------------
with job_group(spark, "score_rfm", "Compute RFM scores and segments"):
    # 先計算分位數界線（簡單切 3 等份）
    r_bounds = base_df.approxQuantile("recency", [0.33, 0.66], 0.01)
    f_bounds = base_df.approxQuantile("frequency", [0.33, 0.66], 0.01)
    m_bounds = base_df.approxQuantile("monetary", [0.33, 0.66], 0.01)

    logger.info(f"R bounds (recency): {r_bounds}")
    logger.info(f"F bounds (frequency): {f_bounds}")
    logger.info(f"M bounds (monetary): {m_bounds}")

    # Recency：越小越好 → 3 分最好
    rfm_scored_df = (
        base_df
        .withColumn(
            "r_score",
            f.when(f.col("recency") <= f.lit(r_bounds[0]), f.lit(3))
             .when(f.col("recency") <= f.lit(r_bounds[1]), f.lit(2))
             .otherwise(f.lit(1))
        )
        # Frequency：越高越好 → 3 分最好
        .withColumn(
            "f_score",
            f.when(f.col("frequency") <= f.lit(f_bounds[0]), f.lit(1))
             .when(f.col("frequency") <= f.lit(f_bounds[1]), f.lit(2))
             .otherwise(f.lit(3))
        )
        # Monetary：越高越好 → 3 分最好
        .withColumn(
            "m_score",
            f.when(f.col("monetary") <= f.lit(m_bounds[0]), f.lit(1))
             .when(f.col("monetary") <= f.lit(m_bounds[1]), f.lit(2))
             .otherwise(f.lit(3))
        )
        .withColumn(
            "rfm_segment",
            f.concat(
                f.col("r_score").cast("string"),
                f.col("f_score").cast("string"),
                f.col("m_score").cast("string"),
            )
        )
        .drop("r_score", "f_score", "m_score")
    )

    logger.info("RFM scores and segments computed")

# --------------------------------------------------------
# 8) Gold DQ：validate_gold_table
# --------------------------------------------------------
with job_group(spark, "dq_validate_gold_rfm", "Gold DQ for RFM table"):
    valid_df, invalid_df, dq_metrics = validate_gold_table(
        rfm_scored_df,
        rules=gold_rules,
        run_id=run_id,
    )

    logger.info(f"Gold DQ metrics (RFM) | {dq_metrics}")

# --------------------------------------------------------
# 9) 不良品寫入 Gold _quarantine
# --------------------------------------------------------
with job_group(spark, "write_gold_rfm_quarantine", "Write invalid RFM rows to quarantine"):
    invalid_cnt = invalid_df.count()
    if invalid_cnt > 0:
        invalid_df.write.format("delta").mode("append").save(invalid_path)
        logger.info(
            f"Invalid RFM rows written to {invalid_path} | rows={invalid_cnt}"
        )
    else:
        logger.info("No invalid rows found for RFM")

# --------------------------------------------------------
# 10) Critical DQ 判斷（目前僅檢查 duplicate_pk）
# --------------------------------------------------------
duplicate_count = 0.0
for k, v in dq_metrics.items():
    if k.startswith("error_count:duplicate_pk:"):
        duplicate_count += v

if duplicate_count > 0:
    msg = f"Gold DQ Critical: duplicate_count={duplicate_count} > 0. Abort writing RFM table."
    logger.error(msg)
    raise RuntimeError(msg)

# --------------------------------------------------------
# 11) DQ_metrics 寫入 Gold _dq_metrics
# --------------------------------------------------------
with job_group(spark, "write_gold_rfm_metrics", "Write gold DQ metrics for RFM"):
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
# 12) Schema 驗證
# --------------------------------------------------------
with open(rfm_schema_path, "r", encoding="utf-8") as f_schema:
    schema_def = json.load(f_schema)

with job_group(spark, "schema_validation_rfm", "Validate schema for RFM table"):
    schema_valid_df, schema_errors_df, schema_metrics = validate_schema(
        valid_df,
        schema_def=schema_def,
        run_id=run_id,
    )

    logger.info(f"Schema validation metrics (RFM) | {schema_metrics}")

    if schema_metrics["schema_error_count"] > 0:
        schema_errors_df.write.mode("append").parquet(schema_error_path)
        logger.error(
            f"Schema validation failed for RFM | "
            f"errors={schema_metrics['schema_error_count']} | "
            f"run_id={run_id}"
        )
        raise ValueError(f"Schema validation failed for RFM, run_id={run_id}")

# --------------------------------------------------------
# 13) 良品 UPSERT 至 Gold RFM table
# --------------------------------------------------------
with job_group(spark, "write_gold_rfm", "Write valid RFM records to Delta table"):
    if DeltaTable.isDeltaTable(spark, rfm_gold_dir):
        tgt = DeltaTable.forPath(spark, rfm_gold_dir)
        (
            tgt.alias("t")
            .merge(
                schema_valid_df.alias("s"),
                "t.user_id = s.user_id AND t.store_id = s.store_id",
            )
            .whenMatchedUpdate(
                set={
                    "recency": "s.recency",
                    "frequency": "s.frequency",
                    "monetary": "s.monetary",
                    "first_purchase_date": "s.first_purchase_date",
                    "last_purchase_date": "s.last_purchase_date",
                    "total_amount_sum": "s.total_amount_sum",
                    "final_amount_sum": "s.final_amount_sum",
                    "discount_sum": "s.discount_sum",
                    "rfm_segment": "s.rfm_segment",
                    "_run_id": "s._run_id",
                    "updated_at": "current_timestamp()",
                }
            )
            .whenNotMatchedInsert(
                values={
                    "user_id": "s.user_id",
                    "store_id": "s.store_id",
                    "recency": "s.recency",
                    "frequency": "s.frequency",
                    "monetary": "s.monetary",
                    "first_purchase_date": "s.first_purchase_date",
                    "last_purchase_date": "s.last_purchase_date",
                    "total_amount_sum": "s.total_amount_sum",
                    "final_amount_sum": "s.final_amount_sum",
                    "discount_sum": "s.discount_sum",
                    "rfm_segment": "s.rfm_segment",
                    "_run_id": "s._run_id",
                    "created_at": "s.created_at",
                    "updated_at": "s.updated_at",
                }
            )
            .execute()
        )
        logger.info(f"Upserted RFM fact into existing Delta table | path={rfm_gold_dir}")
    else:
        logger.info(f"Creating new gold RFM table | path={rfm_gold_dir}")
        (
            schema_valid_df
            .write
            .format("delta")
            .mode("overwrite")
            .save(rfm_gold_dir)
        )

logger.info(f"Pipeline Finished: {pipeline_name}, run_id={run_id}")
