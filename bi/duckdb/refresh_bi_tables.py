# bi/duckdb/refresh_bi_tables.py
from __future__ import annotations

import os
import re
from pathlib import Path

import duckdb


# --------------------------------------------------
# 基本路徑設定
# --------------------------------------------------
project_root = Path(__file__).resolve().parents[2]

duckdb_path = project_root / "bi" / "duckdb" / "bi.duckdb"
sql_dir = project_root / "sql"/ "metastore"

silver_path = project_root / "data" / "silver"
silver_dq_path = project_root / "data" / "silver" / "_dq_metrics"
silver_quarantine_path = project_root / "data" / "silver" / "_quarantine"

gold_path = project_root / "data" / "gold"
gold_dq_path = project_root / "data" / "gold" / "_dq_metrics"
gold_quarantine_path = project_root / "data" / "gold" / "_quarantine"

export_path = project_root / "data" / "export"
export_dq_path = project_root / "data"  / "export" / "dq"
export_quarantine_path = project_root / "data"  / "export" / "quarantine"

# --------------------------------------------------
# 簡單的 ${VAR} 替換
# --------------------------------------------------
_var_pattern = re.compile(r"\$\{([A-Z0-9_]+)\}")

def render_sql(sql_text: str, variables: dict[str, str]) -> str:
    def repl(match: re.Match) -> str:
        key = match.group(1)
        if key not in variables:
            raise KeyError(f"SQL variable not provided: {key}")
        return variables[key]
    return _var_pattern.sub(repl, sql_text)


def split_statements(sql_text: str) -> list[str]:
    """
    非完整 SQL parser，但足夠應付一般 DDL/DML：
    - 以 ; 分隔
    - 忽略空白段落
    """
    parts = [p.strip() for p in sql_text.split(";")]
    return [p for p in parts if p]


def run_sql_files(con: duckdb.DuckDBPyConnection, sql_files: list[Path], variables: dict[str, str]) -> None:
    for fp in sql_files:
        raw = fp.read_text(encoding="utf-8")
        rendered = render_sql(raw, variables)
        statements = split_statements(rendered)

        print(f"[duckdb] running {fp.name} ({len(statements)} statements)")
        for stmt in statements:
            con.execute(stmt)


def main() -> None:
    variables = {
        "SILVER_PATH": str(silver_path).replace("\\", "/"),
        "SILVER_DQ_PATH": str(silver_dq_path).replace("\\", "/"),
        "SILVER_QUARANTINE_PATH": str(silver_quarantine_path).replace("\\", "/"),
        "GOLD_PATH": str(gold_path).replace("\\", "/"),
        "GOLD_DQ_PATH": str(gold_dq_path).replace("\\", "/"),
        "GOLD_QUARANTINE_PATH": str(gold_quarantine_path).replace("\\", "/"),
        "EXPORT_PATH": str(export_path).replace("\\", "/"),
        "EXPORT_DQ_PATH": str(export_dq_path).replace("\\", "/"),
        "EXPORT_QUARANTINE_PATH": str(export_quarantine_path).replace("\\", "/"),
    }

    sql_files = sorted(sql_dir.glob("*.sql"))
    if not sql_files:
        raise FileNotFoundError(f"No .sql files found in: {sql_dir}")

    runner_db_path = project_root / "bi" / "duckdb" / "runner.duckdb"
    con = duckdb.connect(str(runner_db_path))

    con.execute("INSTALL delta")
    con.execute("LOAD delta")

    con.execute(f"ATTACH '{duckdb_path.as_posix()}' AS lakehouse_bi;")
    con.execute("USE lakehouse_bi;")

    # （可選）讓相對路徑更好用；你這邊都用絕對路徑其實不用
    con.execute(f"SET home_directory='{project_root.as_posix()}'")

    run_sql_files(con, sql_files, variables)

    con.close()
    print("[duckdb] done")


if __name__ == "__main__":
    main()
