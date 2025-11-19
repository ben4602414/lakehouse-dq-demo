from typing import Dict, Any, Tuple
import os

from pyspark.sql import DataFrame, functions as f, types as t

# 簡單型別對照（可以依需求擴充）
spark_type_map: dict[str, t.DataType] = {
    "string": t.StringType(),
    "int": t.IntegerType(),
    "integer": t.IntegerType(),
    "long": t.LongType(),
    "double": t.DoubleType(),
    "float": t.FloatType(),
    "boolean": t.BooleanType(),
    "date": t.DateType(),
    "timestamp": t.TimestampType(),
}


def validate_schema(
    df: DataFrame,
    schema_def: Dict[str, Any],
    run_id: str | None = None,
) -> Tuple[DataFrame, DataFrame, Dict[str, Any]]:
    """
    schema 驗證工具（不做 enum / allowed_in，因為你已在 validate_dim 中處理）。

    檢查內容：
      1) 欄位是否齊全（missing / extra）
      2) 欄位型別是否符合 schema 中定義
         - 若 schema_def["strict_type"] = False，則嘗試 cast 後再使用
         - 若 strict_type = True，則只記錄錯誤不 cast

    回傳：
      df_casted    : 若有需要且允許，已經 cast 過型別的 df
      errors_df    : schema 層面的錯誤（每筆錯誤一列，row_id 為 None）
      metrics      : {
                       "run_id": ...,
                       "row_count": ...,
                       "schema_error_count": ...,
                       "missing_column_count": ...,
                       "extra_column_count": ...,
                       "type_mismatch_column_count": ...
                     }
    """
    if run_id is None:
        run_id = os.getenv("RUN_ID", "unknown_run")

    fields = schema_def.get("fields", [])
    strict_type = schema_def.get("strict_type", False)

    expected_cols = [f["name"] for f in fields]
    df_cols = df.columns

    missing_cols = [c for c in expected_cols if c not in df_cols]
    extra_cols = [c for c in df_cols if c not in expected_cols]

    # 準備錯誤 DataFrame 的 schema
    error_schema = t.StructType(
        [
            t.StructField("row_id", t.StringType(), True),      # schema 層通常是 None
            t.StructField("field", t.StringType(), True),
            t.StructField("error_type", t.StringType(), True),
            t.StructField("detail", t.StringType(), True),
            t.StructField("run_id", t.StringType(), True),
        ]
    )

    spark = df.sql_ctx.sparkSession
    errors_list: list[dict[str, Any]] = []

    # 1) 欄位缺少
    for col_name in missing_cols:
        errors_list.append(
            {
                "row_id": None,
                "field": col_name,
                "error_type": "missing_column",
                "detail": "column defined in schema but not found in dataframe",
                "run_id": run_id,
            }
        )

    # 2) 欄位多出
    for col_name in extra_cols:
        errors_list.append(
            {
                "row_id": None,
                "field": col_name,
                "error_type": "unexpected_column",
                "detail": "column exists in dataframe but not defined in schema",
                "run_id": run_id,
            }
        )

    # 3) 型別檢查 / cast
    df_casted = df
    type_mismatch_columns: list[str] = []

    # 先建 dtypes dict，方便查詢
    dtypes_map = {name: dtype for name, dtype in df.dtypes}

    for field_def in fields:
        name = field_def["name"]
        expected_type_str = field_def.get("type", "string").lower()

        # 若 df 裡沒有這個欄位就略過（已經在 missing_cols 記錄）
        if name not in dtypes_map:
            continue

        actual_type_str = dtypes_map[name].lower()

        # 目標型別（Spark DataType）
        target_type = spark_type_map.get(expected_type_str, t.StringType())

        if actual_type_str != expected_type_str:
            type_mismatch_columns.append(name)
            errors_list.append(
                {
                    "row_id": None,
                    "field": name,
                    "error_type": "type_mismatch",
                    "detail": f"expected={expected_type_str}, actual={actual_type_str}",
                    "run_id": run_id,
                }
            )
            if not strict_type:
                df_casted = df_casted.withColumn(name, f.col(name).cast(target_type))

    # 把錯誤 list 寫進 errors_df
    if errors_list:
        errors_df = spark.createDataFrame(errors_list, schema=error_schema)
    else:
        errors_df = spark.createDataFrame([], schema=error_schema)

    row_count = df.count()

    metrics: Dict[str, Any] = {
        "run_id": run_id,
        "row_count": row_count,
        "schema_error_count": errors_df.count(),
        "missing_column_count": len(missing_cols),
        "extra_column_count": len(extra_cols),
        "type_mismatch_column_count": len(type_mismatch_columns),
    }

    return df_casted, errors_df, metrics
