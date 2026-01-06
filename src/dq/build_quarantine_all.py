from __future__ import annotations

from pathlib import Path
from typing import List, Tuple, Any
import json

import pandas as pd
import numpy as np


def parse_layer_and_table(file_path: Path) -> Tuple[str, str]:
    stem = file_path.stem
    if "__" not in stem:
        raise ValueError(f"Invalid parquet file name (missing '__'): {file_path.name}")

    layer, table_name = stem.split("__", 1)
    layer = layer.strip().lower()
    table_name = table_name.strip()

    if layer not in {"gold", "silver"}:
        raise ValueError(f"Invalid layer '{layer}' in file name: {file_path.name}")

    return layer, table_name


def _normalize_error_reasons(x: Any) -> str:
    """
    將 error_reasons 正規化成可 hash 的字串 key：
    - ndarray/list/tuple/set -> JSON string（排序 + 去重，讓 key 穩定）
    - None/NaN -> 空字串
    - 其他 -> str(x)
    """
    if x is None:
        return ""

    # pandas 可能會是 NaN（float）
    try:
        if pd.isna(x):
            return ""
    except Exception:
        pass

    # numpy array / list / tuple / set
    if isinstance(x, np.ndarray):
        x = x.tolist()

    if isinstance(x, (list, tuple, set)):
        # 轉成 list，去重並排序，避免同內容不同順序造成不同 key
        items = [str(i) for i in x if i is not None and str(i) != ""]
        items = sorted(set(items))
        return json.dumps(items, ensure_ascii=False)

    # 已經是字串或其他型別
    return str(x)


def summarize_one_quarantine_parquet(file_path: Path) -> pd.DataFrame:
    layer, table_name = parse_layer_and_table(file_path)

    df = pd.read_parquet(file_path, engine="pyarrow")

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
            f"Existing cols={list(df.columns)}"
        )

    # ✅ 關鍵修正：讓 error_reasons 可 groupby
    df = df[required_cols].copy()
    df["error_reasons"] = df["error_reasons"].map(_normalize_error_reasons)

    grouped = (
        df.groupby(required_cols, dropna=False)
          .size()
          .reset_index(name="record_count")
    )

    out = grouped.rename(
        columns={
            src_run_id_col: "run_id",
            src_checked_at_col: "checked_at",
        }
    )
    out["layer"] = layer
    out["table_name"] = table_name

    out = out[
        ["layer", "table_name", "error_reasons", "run_id", "checked_at", "record_count"]
    ]

    return out


def build_quarantine_summary(quarantine_path: Path, output_path: Path) -> Path:
    quarantine_path = quarantine_path.resolve()
    output_path = output_path.resolve()
    output_path.mkdir(parents=True, exist_ok=True)

    parquet_files = sorted(quarantine_path.rglob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found under: {quarantine_path}")

    frames: List[pd.DataFrame] = []
    for fp in parquet_files:
        frames.append(summarize_one_quarantine_parquet(fp))

    final_df = pd.concat(frames, ignore_index=True)

    final_file = output_path / "quarantine_all.parquet"
    final_df.to_parquet(final_file, index=False, engine="pyarrow")

    return final_file


if __name__ == "__main__":
    # [資料夾設定]
    project_root = Path(__file__).resolve().parents[2]
    quarantine_path = project_root / "data" / "export" / "quarantine"
    output_path = project_root / "data" / "export" / "dq"

    out_path = build_quarantine_summary(quarantine_path, output_path)
    print(f"[ok] wrote: {out_path}")
