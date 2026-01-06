from __future__ import annotations

from pathlib import Path
from typing import List, Tuple
import shutil

from pyspark.sql import DataFrame
from pyspark.sql import functions as f

from src.spark_session import get_spark


def parse_layer_and_table(file_path: Path) -> Tuple[str, str]:
    """
    Step 2:
    parquet 檔名格式假設為: "{layer}__{table_name}.parquet"
    例: "gold__fact_rfm.parquet" -> ("gold", "fact_rfm")
    """
    stem = file_path.stem  # 去掉 .parquet
    if "__" not in stem:
        raise ValueError(f"Invalid parquet file name (missing '__'): {file_path.name}")

    layer, table_name = stem.split("__", 1)
    layer = layer.strip().lower()
    table_name = table_name.strip()

    if layer not in {"gold", "silver"}:
        raise ValueError(f"Invalid layer '{layer}' in file name: {file_path.name}")

    return layer, table_name


def summarize_one_quarantine_parquet(spark, file_path: Path) -> DataFrame:
    """
    Step 1~5 (Spark version):
    - 讀 parquet
    - 依 layer 選欄位
    - groupBy 計數
    - 標準化 run_id / checked_at 欄位
    - 加回 layer / table_name 欄位
    """
    layer, table_name = parse_layer_and_table(file_path)

    df = spark.read.parquet(str(file_path))

    # --------------------------------------------------
    # Step 3: 依 layer 決定原始欄位名稱
    # --------------------------------------------------
    if layer == "gold":
        src_run_id_col = "gold_run_id"
        src_checked_at_col = "gold_checked_at"
    else:
        src_run_id_col = "silver_run_id"
        src_checked_at_col = "silver_checked_at"

    required_cols: List[str] = ["error_reasons", src_run_id_col, src_checked_at_col]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(
            f"Missing required columns in {file_path.name}: {missing}. "
            f"Existing cols={df.columns}"
        )

    # --------------------------------------------------
    # Step 4: groupBy + record_count（先用原始欄位）
    # --------------------------------------------------
    grouped = (
        df.select(*required_cols)
          .groupBy(*required_cols)
          .count()
          .withColumnRenamed("count", "record_count")
    )

    # --------------------------------------------------
    # Step 5: 標準化欄位名稱
    # --------------------------------------------------
    out = (
        grouped
        .withColumnRenamed(src_run_id_col, "run_id")
        .withColumnRenamed(src_checked_at_col, "checked_at")
        .withColumn("layer", f.lit(layer))
        .withColumn("table_name", f.lit(table_name))
    )

    # --------------------------------------------------
    # Step 6: 欄位順序（統一 schema，方便 union / BI）
    # --------------------------------------------------
    out = out.select(
        "layer",
        "table_name",
        "error_reasons",
        "run_id",
        "checked_at",
        "record_count",
    )

    return out


def build_quarantine_summary(quarantine_path: Path, output_path: Path) -> Path:
    quarantine_path = quarantine_path.resolve()
    output_path = output_path.resolve()
    output_path.mkdir(parents=True, exist_ok=True)

    parquet_files = sorted(quarantine_path.rglob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found under: {quarantine_path}")

    spark = get_spark(app_name="dq:quarantine_summary")

    final_df = None
    for fp in parquet_files:
        one = summarize_one_quarantine_parquet(spark, fp)
        final_df = one if final_df is None else final_df.unionByName(
            one, allowMissingColumns=True
        )

    assert final_df is not None

    # --------------------------------------------------
    # 🚩 關鍵：寫到暫存資料夾
    # --------------------------------------------------
    tmp_dir = output_path / "_tmp_quarantine_all"
    final_df.coalesce(1).write.mode("overwrite").parquet(str(tmp_dir))

    # --------------------------------------------------
    # 🚩 找出真正的 parquet 檔
    # --------------------------------------------------
    part_files = list(tmp_dir.glob("part-*.parquet"))
    if len(part_files) != 1:
        raise RuntimeError(
            f"Expected exactly 1 parquet file in {tmp_dir}, got {len(part_files)}"
        )

    final_file = output_path / "quarantine_all.parquet"
    shutil.move(str(part_files[0]), final_file)

    # 清掉 Spark 產生的資料夾
    shutil.rmtree(tmp_dir)

    return final_file


if __name__ == "__main__":
    # [資料夾設定]
    project_root = Path(__file__).resolve().parents[2]
    quarantine_path = project_root / "data" / "export" / "quarantine"
    output_path = project_root / "data" / "export" / "dq"

    out_path = build_quarantine_summary(quarantine_path, output_path)
    print(f"[ok] wrote: {out_path}")
