from __future__ import annotations

import argparse
from pathlib import Path
from typing import Dict, List

import yaml

from src.utils.sql_runner import run_beeline_sql_file


def load_env_config(env_file: Path) -> Dict[str, str]:
    if not env_file.exists():
        raise FileNotFoundError(f"Env config not found: {env_file}")

    data = yaml.safe_load(env_file.read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ValueError("Env config must be a YAML dict")

    # Normalize to str values
    cfg: Dict[str, str] = {}
    for k, v in data.items():
        if v is None:
            continue
        cfg[str(k)] = str(v)
    return cfg


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish metastore objects via WSL beeline")
    parser.add_argument("--env", default="local", help="env name, maps to conf/env/<env>.yml")
    parser.add_argument("--sql-dir", default="sql/metastore", help="directory containing metastore sql files")
    parser.add_argument("--only", default="", help="comma-separated sql filenames to run (e.g. 00_create_db.sql,20_register_gold.sql)")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parents[2]
    env_file = project_root / "conf" / "env" / f"{args.env}.yml"
    sql_dir = project_root / args.sql_dir

    cfg = load_env_config(env_file)

    jdbc_url = cfg.get("jdbc_url", "jdbc:hive2://localhost:10000")
    silver_db = cfg.get("silver_db", "silver")
    gold_db = cfg.get("gold_db", "gold")

    variables = {
        "SILVER_DB": silver_db,
        "GOLD_DB": gold_db,
        "SILVER_PATH": cfg.get("silver_path", ""),
        "GOLD_PATH": cfg.get("gold_path", ""),
    }

    # Basic validation
    if not variables["SILVER_PATH"]:
        raise ValueError("Missing config: silver_path in env yml")
    if not variables["GOLD_PATH"]:
        raise ValueError("Missing config: gold_path in env yml")

    # Default execution order
    default_files: List[str] = [
        "00_create_db.sql",
        "10_register_silver.sql",
        "20_register_gold.sql",
        "90_smoke_test.sql",
    ]

    if args.only.strip():
        selected = [x.strip() for x in args.only.split(",") if x.strip()]
        sql_files = selected
    else:
        sql_files = default_files

    for filename in sql_files:
        sql_file = sql_dir / filename
        print(f"[publish] running: {sql_file}")
        run_beeline_sql_file(
            sql_file=sql_file,
            jdbc_url=jdbc_url,
            variables=variables,
            beeline_cmd="/home/ben/apps/spark-3.5.7-bin-hadoop3/bin/beeline",
        )

    print("[publish] done")


if __name__ == "__main__":
    main()
