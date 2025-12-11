import os
from typing import Tuple, Dict, Any

from pyspark.sql import DataFrame, functions as f
from pyspark.sql import Window


def validate_gold_table(
    df: DataFrame,
    rules: dict,
    run_id: str | None = None,
) -> Tuple[DataFrame, DataFrame, Dict[str, Any]]:
    """
    通用 Gold 層 DQ 檢查工具。

    支援的 rules 欄位：
      - primary_key: ["col1", "col2", ...]
      - not_null: ["colA", "colB", ...]
      - numeric_between: { "colX": [min, max], ... }
      - row_custom: [
            {"expr": "<Spark SQL boolean expr>", "error_code": "xxx"},
            ...
        ]
      - aggregates: [
            {"metric_name": "sum_total_amount", "expr": "sum(total_amount)"},
            ...
        ]

    回傳：
      valid_df  : 通過所有 row-level 檢查的列（保留原欄位 + gold_run_id）
      invalid_df: 有 error_reasons 的列（保留原欄位 + error_reasons + gold_run_id, gold_checked_at）
      metrics   : 統計指標 dict（可直接丟給 metrics_dict_to_df）
    """
    if run_id is None:
        run_id = os.getenv("RUN_ID", "unknown_run")

    primary_key = rules.get("primary_key", []) or []
    not_null_cols = rules.get("not_null", []) or []
    numeric_between = rules.get("numeric_between", {}) or {}
    row_custom = rules.get("row_custom", []) or []
    aggregates = rules.get("aggregates", []) or []

    # --------------------------------------------------
    # 1) PK 重複檢查（duplicate_pk:<cols>）
    # --------------------------------------------------
    df_work = df
    if primary_key:
        w_pk = Window.partitionBy(*primary_key)
        df_work = df_work.withColumn("__pk_count", f.count("*").over(w_pk))
    else:
        df_work = df_work.withColumn("__pk_count", f.lit(1))

    error_tags = []

    if primary_key:
        pk_name = ",".join(primary_key)
        error_tags.append(
            f.when(
                f.col("__pk_count") > 1,
                f.lit(f"duplicate_pk:{pk_name}")
            )
        )

    # --------------------------------------------------
    # 2) not_null 檢查
    # --------------------------------------------------
    for c in not_null_cols:
        if c in df_work.columns:
            error_tags.append(
                f.when(f.col(c).isNull(), f.lit(f"null_violation:{c}"))
            )

    # --------------------------------------------------
    # 3) numeric_between 檢查
    # --------------------------------------------------
    for c, (mn, mx) in numeric_between.items():
        if c in df_work.columns:
            cond = (f.col(c) >= f.lit(mn)) & (f.col(c) <= f.lit(mx))
            error_tags.append(
                f.when(~cond, f.lit(f"numeric_between_violation:{c}[{mn},{mx}]"))
            )

    # --------------------------------------------------
    # 4) row_custom（商業邏輯條件 expr = true 才算通過）
    # --------------------------------------------------
    for item in row_custom:
        expr_str = item["expr"]
        code = item["error_code"]
        # 規則為「expr = false → 記錯」
        error_tags.append(
            f.when(~f.expr(expr_str), f.lit(code))
        )

    # --------------------------------------------------
    # 5) 聚合錯誤 → error_reasons (array<string>)
    # --------------------------------------------------
    if error_tags:
        error_array = f.array(*error_tags)
        errors = f.filter(error_array, lambda x: x.isNotNull())
        errors = f.when(
            errors.isNull(),
            f.array().cast("array<string>")
        ).otherwise(errors)
    else:
        # 沒有任何規則的話，給空 array
        errors = f.array().cast("array<string>")

    df_err = (
        df_work
        .withColumn("error_reasons", errors)
        .drop("__pk_count")
    )

    # --------------------------------------------------
    # 6) 良 / 不良 分流
    # --------------------------------------------------
    is_valid = (f.size(f.col("error_reasons")) == 0)

    valid_df = df_err.filter(is_valid)
    invalid_df = df_err.filter(~is_valid)

    # ============================
    #  VALID DF（覆蓋欄位 + 移除 raw/error 欄位）
    # ============================
    valid_df = (
        valid_df
        # 1. 覆蓋審計欄位
        .withColumn("_run_id", f.lit(run_id))
        .withColumn("created_at", f.current_timestamp())
        .withColumn("updated_at", f.current_timestamp())
    )

    # 移除以 raw 結尾的欄位與 error_reasons
    cols_to_drop = [c for c in valid_df.columns if c.endswith("_raw")] + ["error_reasons"]
    valid_df = valid_df.drop(*cols_to_drop)

    # ============================
    #  INVALID DF（欄位改名 + 保留 error_reasons）
    # ============================
    invalid_df = (
        invalid_df
        # 1. 新增 gold 的欄位
        .withColumn("gold_run_id", f.lit(run_id))
        .withColumn("gold_checked_at", f.current_timestamp())
        # 2. 原本的欄位改名
        .withColumnRenamed("_run_id", "silver_run_id")
        .withColumnRenamed("created_at", "silver_created_at")
        .withColumnRenamed("updated_at", "silver_updated_at")
    )

    # --------------------------------------------------
    # 7) metrics 統計
    # --------------------------------------------------
    agg_total = (
        df_err.agg(
            f.count("*").alias("total_rows"),
            f.sum(f.when(is_valid, 1).otherwise(0)).alias("valid_rows"),
            f.sum(f.when(~is_valid, 1).otherwise(0)).alias("invalid_rows"),
        )
        .collect()[0]
    )

    metrics: Dict[str, Any] = {
        "run_id": run_id,
        "row_count": float(agg_total["total_rows"]),
        "valid_row_count": float(agg_total["valid_rows"]),
        "invalid_row_count": float(agg_total["invalid_rows"]),
    }

    # 各錯誤類型數量：error_count:<err_code>
    err_counts = (
        df_err.withColumn("err", f.explode_outer("error_reasons"))
        .groupBy("err")
        .count()
        .collect()
    )

    for r in err_counts:
        if r["err"] is not None:
            metrics[f"error_count:{r['err']}"] = float(r["count"])

    # --------------------------------------------------
    # 8) aggregates（例如 sum_total_amount, recon_diff）
    # --------------------------------------------------
    if aggregates:
        agg_exprs = [f.expr(a["expr"]).alias(a["metric_name"]) for a in aggregates]
        agg_row = valid_df.agg(*agg_exprs).collect()[0]

        for a in aggregates:
            name = a["metric_name"]
            val = agg_row[name]
            if val is not None:
                # 轉 float 方便 metrics_dict_to_df 當 metric_value
                metrics[name] = float(val)

    return valid_df, invalid_df, metrics
