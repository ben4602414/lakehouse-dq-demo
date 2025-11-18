from pyspark.sql import functions as f
from delta.tables import DeltaTable
import os
from pathlib import Path
from src.utils.logger import get_logger
from src.utils.run_id import generate_run_id
from src.utils.validate_dim import validate_dim
from src.spark_session import get_spark, job_group

# --------------------------------------------------------
# 1️⃣ 初始化 Logger
# --------------------------------------------------------
logger = get_logger(__name__, log_filename="silver_gender.log")

# --------------------------------------------------------
# 2️⃣ 初始化 Spark
# --------------------------------------------------------
pipeline_name = "silver_gender"
run_id = generate_run_id(pipeline_name)
os.environ["RUN_ID"] = run_id

logger.info(f"Pipeline Start: {pipeline_name}, run_id={run_id}")

spark = get_spark(app_name="pipeline:silver:gender")
app_id = spark.sparkContext.applicationId
logger.info(f"Spark initialized | app_id={app_id}")

# --------------------------------------------------------
# 3️⃣ 路徑設定
# --------------------------------------------------------
root = Path(__file__).resolve().parents[3]
schema_path = root / "conf" / "schemas" / "silver" / "date.json"
bronze_dir = root / "data" / "bronze" / "gender"
silver_dir = root / "data" / "silver" / "dim_gender"
invalid_path = root / "data" / "silver_quarantine" / "dim_gender_invalid"
logger.info(f"Paths configured | schema_path={schema_path}, bronze_dir={bronze_dir}, silver_dir={silver_dir}")

# 讀 bronze（Parquet）
bronze_df = spark.read.format("parquet").load(bronze_dir)

# 宣告規則
rules = {
    "primary_key": ["gender"],
    "not_null": ["gender", "gender_name"],
    "allowed_in": {"gender": ["F", "M"]},
    "length_between": {"gender": [1, 1], "gender_name": [1, 10]},
    "trim": ["gender", "gender_name"],
    "upper": ["gender"],
    "deduplicate_on": ["gender"]
    # 也可自訂：
    # "custom": [
    #   {"expr": "gender_name_expected IS NULL AND gender IS NOT NULL", "error_code":"missing_mapping"}
    # ]
}

# 對照（代碼 → 期望中文）
mappings = {
    "gender": {
        "target_col": "gender_name",
        "map": {"F": "女", "M": "男"}
    }
}

valid_df, invalid_df, metrics = validate_dim(
    bronze_df,
    rules=rules,
    mappings=mappings,
    keep_cols = ["source"],   # 若 bronze 有其他你想保留的欄位
    run_id=run_id
)

print("[dq metrics]", metrics)

# 不良品寫 quarantine
invalid_df.write.format("delta").mode("append").save(invalid_path)

# 良品 upsert 到 silver 維度
if DeltaTable.isDeltaTable(spark, silver_dir):
    tgt = DeltaTable.forPath(spark, silver_dir)
    (
        tgt.alias("t")
        .merge(valid_df.alias("s"), "t.gender = s.gender")
        .whenMatchedUpdate(set={
            "gender_name": "s.gender_name",
            "run_id": "s.run_id",
            "ingested_at": "s.ingested_at"
        })
        .whenNotMatchedInsert(values={
            "gender": "s.gender",
            "gender_name": "s.gender_name",
            "run_id": "s.run_id",
            "ingested_at": "s.ingested_at"
        })
        .execute()
    )
else:
    valid_df.write.format("delta").mode("overwrite").save(silver_dir)
