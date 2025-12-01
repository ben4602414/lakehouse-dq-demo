import os
import logging
from pyspark.sql import functions as f

logger = logging.getLogger(__name__)


def _make_map_lit(mapping: dict):
    """把 Python dict 轉成 Spark map literal。"""
    return f.create_map([f.lit(x) for kv in mapping.items() for x in kv])


def _normalize_mappings(mappings_raw: dict | None) -> dict:
    """
    若 mappings_raw 內含 "fields"，則直接取 fields。
    否則假設 mappings_raw 就是純 mapping dict。
    """
    if not mappings_raw:
        return {}

    # 讀取 fields
    if "fields" in mappings_raw and isinstance(mappings_raw["fields"], dict):
        return mappings_raw["fields"]

    # 挑出所有含 map 的項目
    return {
        k: v
        for k, v in mappings_raw.items()
        if isinstance(v, dict) and "map" in v and "target_col" in v
    }


def validate_table(
    df,
    rules: dict,
    mappings: dict | None = None,
    keep_cols: list[str] | None = None,
    run_id: str | None = None,
    fk_refs: dict | None = None,  # FK 參考表集合，例如 {"dim_user": dim_user_df}
):
    """
    通用維度/代碼/事實表驗證小工具。

    參數
    ----
    df : DataFrame
        bronze 層讀進來的 DataFrame（任何欄位數量皆可）
    rules : dict
        宣告式規則：
        {
          "primary_key": ["gender"],          # or ["code","subcode"]
          "not_null": ["gender","gender_name"],
          "allowed_in": { "gender": ["F","M"] },

          // 字串長度檢查
          "length_between": { "gender": [1,1], "gender_name": [1,10] },

          // 空白與大小寫標準化
          "trim": ["gender","gender_name"],   # 要求修剪後等於自身（否則記為 whitespace_issue）
          "upper": ["gender"],                # 轉大寫

          // 良品去重鍵（預設用 primary_key）
          "deduplicate_on": ["gender"],

          // 🆕 數值檢查：numeric_between（包含邊界）
          "numeric_between": { "qty": [1, 9999], "amount": [0, 1000000] },

          // 🆕 FK 檢查（搭配 fk_refs 使用）
          "foreign_keys": [
              {
                  "fk_cols": ["user_id"],
                  "ref": "dim_user",        # 對應 fk_refs 的 key
                  "ref_cols": ["user_id"],  # 可省略，預設同 fk_cols
                  "error_code": "fk_user_missing"
              }
          ],

          // 自定義條件（expr=false 記錯）
          "custom": [
              {"expr": "gender_name_expected IS NULL AND gender IS NOT NULL",
               "error_code": "missing_mapping"}
          ]
        }
    mappings : dict | None
        對照規則，用來做欄位一致性檢查與產生 *_expected 欄位。
        可以是：
          - 純 mapping dict（舊版設計）
          - 含 metadata 的設定檔（例如 gender_mapping.json）
    keep_cols : list[str] | None
        要在輸出保留的其他欄位（例如 source, ingested_at_raw 等）
    run_id : str | None
        寫入審計欄位；不提供則從環境變數 RUN_ID 取用，否則標記 unknown_run
    fk_refs : dict[str, DataFrame] | None
        FK 檢查用的參考表集合，例如 {"dim_user": dim_user_df, "dim_product": dim_product_df}

    回傳
    ----
    valid_df, invalid_df, metrics_dict
    """
    keep_cols = keep_cols or []
    primary_key = rules.get("primary_key", [])
    dedup_on = rules.get("deduplicate_on", primary_key)

    if run_id is None:
        run_id = os.getenv("RUN_ID", "unknown_run")

    # 把 mappings 正規化成內部統一格式
    norm_mappings = _normalize_mappings(mappings) if mappings else {}

    trim_cols = rules.get("trim", []) or []
    upper_cols = rules.get("upper", []) or []

    # 為了追蹤來源的 bronze metadata
    if "_run_id" in df.columns:
        df = df.withColumnRenamed("_run_id", "bronze_run_id")
    if "_ingested_at" in df.columns:
        df = df.withColumnRenamed("_ingested_at", "bronze_ingested_at")

    # --------------------------------------------------
    # 1) 標準化：trim / upper
    # --------------------------------------------------
    df_std = df

    # 只為 trim 欄位備份 __raw__{col}，因為只有 trim 需要「原始 vs trim(原始)」來判斷錯誤
    for c in trim_cols:
        if c in df_std.columns:
            df_std = df_std.withColumn(f"__raw__{c}", f.col(c))

    # trim：標準化（會覆蓋原欄位）
    for c in trim_cols:
        if c in df_std.columns:
            df_std = df_std.withColumn(c, f.trim(f.col(c)))

    # upper：純標準化（不做錯誤偵測，所以不需要備份 raw）
    for c in upper_cols:
        if c in df_std.columns:
            df_std = df_std.withColumn(c, f.upper(f.col(c)))

    # --------------------------------------------------
    # 2) 產生 *_expected（若有 mappings）
    # --------------------------------------------------
    df_chk = df_std
    if norm_mappings:
        for src_col, spec in norm_mappings.items():
            tgt_col = spec["target_col"]
            mp = spec["map"]
            mp_expr = _make_map_lit(mp)
            exp_col = f"{tgt_col}_expected"
            df_chk = df_chk.withColumn(exp_col, mp_expr[f.col(src_col)])

    # --------------------------------------------------
    # 2.5) FK 預處理（為每個 FK 檢查加上 helper 欄位）
    # --------------------------------------------------
    fk_rules = rules.get("foreign_keys", []) or []
    if fk_rules and fk_refs is None:
        raise ValueError("[validate_dim] foreign_keys specified in rules "
                         "but fk_refs is None.")

    for idx, fk_rule in enumerate(fk_rules):
        ref_name = fk_rule["ref"]
        fk_cols = fk_rule["fk_cols"]
        ref_cols = fk_rule.get("ref_cols", fk_cols)
        code = fk_rule.get(
            "error_code",
            f"fk_missing:{','.join(fk_cols)}->{ref_name}"
        )

        if fk_refs is None or ref_name not in fk_refs:
            raise ValueError(
                f"[validate_dim] foreign_keys rule refers to '{ref_name}', "
                "but it is not provided in fk_refs."
            )

        ref_df = fk_refs[ref_name].select(*ref_cols).dropDuplicates()

        # 避免欄位名稱衝突，幫 ref 欄位加上 __fk_{idx}_ 前綴
        renamed_cols = []
        ref_for_join = ref_df
        for rc in ref_cols:
            new_name = f"__fk_{idx}_{rc}"
            ref_for_join = ref_for_join.withColumnRenamed(rc, new_name)
            renamed_cols.append(new_name)

        # 建立 join 條件：df_chk[fk_col] == ref_for_join[對應欄位]
        join_cond = [
            df_chk[fk_c] == ref_for_join[renamed_cols[i]]
            for i, fk_c in enumerate(fk_cols)
        ]

        # left join，把「有對到 key」的列標記出來
        df_chk = df_chk.join(
            f.broadcast(ref_for_join),
            on=join_cond,
            how="left"
        )

        # 用第一個 renamed_col 是否為 NULL 來判斷有沒有 match 到
        hit_flag_col = f"__fk_hit_{idx}"
        df_chk = df_chk.withColumn(
            hit_flag_col,
            f.when(f.col(renamed_cols[0]).isNotNull(), f.lit(1)).otherwise(f.lit(0))
        )

        # 下面組 error_tags 的時候會用到 hit_flag_col 來掛錯誤
        fk_rule["_hit_flag_col"] = hit_flag_col
        fk_rule["_error_code_resolved"] = code

    # --------------------------------------------------
    # 3) 組合錯誤條件
    # --------------------------------------------------
    error_tags = []

    # not_null
    for c in rules.get("not_null", []):
        if c in df_chk.columns:
            error_tags.append(
                f.when(f.col(c).isNull(), f.lit(f"null_violation:{c}"))
            )

    # allowed_in
    for c, allowed in rules.get("allowed_in", {}).items():
        if c in df_chk.columns:
            error_tags.append(
                f.when(~f.col(c).isin(list(allowed)), f.lit(f"unexpected_code:{c}"))
            )

    # 字串長度 length_between
    for c, (mn, mx) in rules.get("length_between", {}).items():
        if c in df_chk.columns:
            cond = (f.length(f.col(c)) >= f.lit(mn)) & (f.length(f.col(c)) <= f.lit(mx))
            error_tags.append(f.when(~cond, f.lit(f"length_violation:{c}")))

    # 🆕 數值檢查：numeric_between（包含邊界）
    for c, (mn, mx) in rules.get("numeric_between", {}).items():
        if c in df_chk.columns:
            cond = (f.col(c) >= f.lit(mn)) & (f.col(c) <= f.lit(mx))
            error_tags.append(
                f.when(~cond, f.lit(f"numeric_between_violation:{c}[{mn},{mx}]"))
            )

    # trim 要求（修剪後應等於自身）
    for c in trim_cols:
        raw_col_name = f"__raw__{c}"
        if c in df_chk.columns:
            if raw_col_name not in df_chk.columns:
                raise ValueError(
                    f"[validate_dim] trim rule configured for '{c}', "
                    f"but backup column '{raw_col_name}' not found. "
                    "Check if the column exists in source df or trim pipeline is modified."
                )

            raw_expr = f.col(raw_col_name)
            cond = (raw_expr == f.trim(raw_expr))
            error_tags.append(f.when(~cond, f.lit(f"whitespace_issue:{c}")))

    # 映射一致性（mappings：src_col -> target_col）
    if norm_mappings:
        for src_col, spec in norm_mappings.items():
            tgt_col = spec["target_col"]
            exp_col = f"{tgt_col}_expected"
            if tgt_col in df_chk.columns and exp_col in df_chk.columns:
                cond = (f.col(tgt_col).isNull() | (f.col(tgt_col) == f.col(exp_col)))
                error_tags.append(
                    f.when(~cond, f.lit(f"name_mismatch:{src_col}->{tgt_col}"))
                )

    # FK 檢查：前面 join 時已加上 __fk_hit_xx 欄位，這裡直接掛錯誤
    for fk_rule in fk_rules:
        hit_flag_col = fk_rule["_hit_flag_col"]
        code = fk_rule["_error_code_resolved"]
        if hit_flag_col in df_chk.columns:
            error_tags.append(
                f.when(f.col(hit_flag_col) == 0, f.lit(code))
            )

    # 自訂規則（expr=false 記錯）
    for item in rules.get("custom", []):
        expr = item["expr"]
        code = item["error_code"]
        error_tags.append(f.when(~f.expr(expr), f.lit(code)))

    # --------------------------------------------------
    # 4) 聚合錯誤 → error_reasons
    # --------------------------------------------------
    error_array = f.array(*error_tags)
    # 移除 NULL
    errors = f.filter(error_array, lambda x: x.isNotNull())

    # 若為 NULL → 用空 array
    errors = f.when(
        errors.isNull(),
        f.array().cast("array<string>")
    ).otherwise(errors)

    df_err = df_chk.withColumn("error_reasons", errors)
    df_err = df_err.withColumn("_run_id", f.lit(run_id))

    # --------------------------------------------------
    # 5) 良/不良分流
    # --------------------------------------------------
    is_valid = (f.size(f.col("error_reasons")) == 0)

    expected_cols = [c for c in df_err.columns if c.endswith("_expected")]
    valid_cols = list(
        dict.fromkeys(
            [
                c for c in df_err.columns
                if not (
                    c.endswith("_expected")
                    or c == "error_reasons"
                    or c == "bronze_run_id"
                    or c == "bronze_ingested_at"
                    or c.startswith("__raw__")
                    or c.startswith("__fk_")  # 把 FK helper 欄位排除
                )
            ]
            + keep_cols
        )
    )

    valid_df = df_err.filter(is_valid).select(*valid_cols)
    invalid_df = (
        df_err.filter(~is_valid)
        .select(*(df.columns + expected_cols + ["error_reasons", "_run_id"]))
    )

    # --------------------------------------------------
    # 6) 良品去重（預設用 primary_key）
    # --------------------------------------------------
    if dedup_on:
        valid_df = valid_df.dropDuplicates(dedup_on)

    # --------------------------------------------------
    # 7) 審計欄位
    # --------------------------------------------------
    invalid_df = invalid_df.withColumn("silver_checked_at", f.current_timestamp())
    invalid_df = invalid_df.withColumnRenamed("_run_id", "silver_run_id")

    # --------------------------------------------------
    # 8) 指標度量（metrics）
    # --------------------------------------------------
    metrics_row = (
        df_err.agg(
            f.count("*").alias("total_rows"),
            f.sum(f.when(is_valid, 1).otherwise(0)).alias("valid_rows"),
            f.sum(f.when(~is_valid, 1).otherwise(0)).alias("invalid_rows"),
        ).collect()[0]
    )

    # 各錯誤類型數
    err_counts = (
        df_err.withColumn("err", f.explode_outer("error_reasons"))
        .groupBy("err")
        .count()
        .collect()
    )

    metrics: dict[str, float | int | str] = {
        "run_id": run_id,
        "row_count": metrics_row["total_rows"],
        "valid_row_count": metrics_row["valid_rows"],
        "invalid_row_count": metrics_row["invalid_rows"],
    }

    # 依錯誤類型拆成多個 metric_name
    for r in err_counts:
        if r["err"] is not None:
            metrics[f"error_count:{r['err']}"] = r["count"]

    return valid_df, invalid_df, metrics
