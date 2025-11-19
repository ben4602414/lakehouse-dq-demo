from typing import Dict, Any, List
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame, functions as f, types as t


METRICS_SCHEMA = t.StructType(
    [
        t.StructField("table_name", t.StringType(), False),
        t.StructField("layer", t.StringType(), False),
        t.StructField("validation_type", t.StringType(), False),
        t.StructField("metric_name", t.StringType(), False),
        t.StructField("metric_value", t.DoubleType(), True),
        t.StructField("run_id", t.StringType(), False),
        t.StructField("pipeline_name", t.StringType(), False),
        t.StructField("checked_at", t.TimestampType(), False),
    ]
)


def metrics_dict_to_df(
    spark: SparkSession,
    metrics: Dict[str, Any],
    *,
    table_name: str,
    layer: str,
    validation_type: str,  # "schema" or "dimension_dq"
    pipeline_name: str,
) -> DataFrame:
    """
    將 metrics dict 轉成符合共用表 schema 的 DataFrame。
    只會把 value 為 int/float 的欄位轉成 metric_value，其餘略過。
    """
    run_id = str(metrics.get("run_id", "unknown_run"))
    checked_at = datetime.utcnow()

    rows: List[Dict[str, Any]] = []
    for name, value in metrics.items():
        if name == "run_id":
            continue
        # 只收數值型 metrics
        if isinstance(value, (int, float)):
            rows.append(
                {
                    "table_name": table_name,
                    "layer": layer,
                    "validation_type": validation_type,
                    "metric_name": name,
                    "metric_value": float(value),
                    "run_id": run_id,
                    "pipeline_name": pipeline_name,
                    "checked_at": checked_at,
                }
            )

    if rows:
        df = spark.createDataFrame(rows, schema=METRICS_SCHEMA)
    else:
        # 沒有任何 numeric metric，就回傳空表方便 union
        df = spark.createDataFrame([], schema=METRICS_SCHEMA)

    return df
