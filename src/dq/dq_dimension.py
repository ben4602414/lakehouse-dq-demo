from pathlib import Path
import pandas as pd

def build_dim_run_key():
    # --------------------------------------------------
    # Path setting
    # --------------------------------------------------
    project_root = Path(__file__).resolve().parents[2]
    dq_path = project_root / "data" / "export" / "dq"

    input_file = dq_path / "dq_metrics_all.parquet"
    output_file = dq_path / "dim_run_key.parquet"

    # --------------------------------------------------
    # Read parquet
    # --------------------------------------------------
    if not input_file.exists():
        raise FileNotFoundError(f"File not found: {input_file}")

    df = pd.read_parquet(input_file)

    # --------------------------------------------------
    # Select + distinct
    # --------------------------------------------------
    dim_run_key_df = (
        df[["table_name", "layer", "run_id"]]
        .drop_duplicates()
        .reset_index(drop=True)
    )

    # --------------------------------------------------
    # Write parquet
    # --------------------------------------------------
    dq_path.mkdir(parents=True, exist_ok=True)
    dim_run_key_df.to_parquet(output_file, index=False)

    print(f"[OK] dim_run_key parquet written to: {output_file}")
    print(f"[INFO] row count: {len(dim_run_key_df)}")


if __name__ == "__main__":
    build_dim_run_key()
