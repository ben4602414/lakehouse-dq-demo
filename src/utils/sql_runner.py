from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Dict, List, Optional


_placeholder_pattern = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _render_sql(sql_text: str, variables: Dict[str, str]) -> str:
    """
    Replace placeholders like ${GOLD_PATH} with variables["GOLD_PATH"].
    """
    def repl(match: re.Match) -> str:
        key = match.group(1)
        if key not in variables:
            raise KeyError(f"Missing SQL variable: {key}")
        return variables[key]

    return _placeholder_pattern.sub(repl, sql_text)


def run_beeline_sql_file(
    *,
    sql_file: Path,
    jdbc_url: str,
    variables: Optional[Dict[str, str]] = None,
    wsl_cmd: str = "wsl",
    beeline_cmd: str,
    extra_beeline_args: Optional[List[str]] = None,
    encoding: str = "utf-8",
) -> None:
    """
    Run a SQL file through WSL beeline.

    Strategy:
    - Read SQL file on Windows
    - Render placeholders (optional)
    - Write a temp SQL file to WSL path via /tmp
    - Execute: wsl beeline -u <jdbc_url> -f <temp.sql>

    Notes:
    - This avoids Windows/WSL path mismatch by always executing a WSL-local temp file.
    """
    sql_file = sql_file.resolve()
    if not sql_file.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_file}")

    sql_text = sql_file.read_text(encoding=encoding)

    variables = variables or {}
    rendered_sql = _render_sql(sql_text, variables) if variables else sql_text

    # Create a WSL temp file name based on the sql filename
    tmp_basename = f"metastore_{sql_file.stem}.sql"
    wsl_tmp_path = f"/tmp/{tmp_basename}"

    # Write rendered SQL into WSL temp file
    # Use: wsl bash -lc "cat > /tmp/xxx.sql <<'EOF'\n...\nEOF"
    heredoc_cmd = (
        "bash -lc "
        + _bash_heredoc_write_command(wsl_tmp_path, rendered_sql)
    )
    subprocess.run([wsl_cmd, "bash", "-lc", _bash_heredoc_write_command(wsl_tmp_path, rendered_sql)], check=True)

    cmd: List[str] = [wsl_cmd, beeline_cmd, "-u", jdbc_url, "-f", wsl_tmp_path]
    if extra_beeline_args:
        cmd.extend(extra_beeline_args)

    result = subprocess.run(cmd, text=True, capture_output=True)

    if result.returncode != 0:
        msg = (
            f"Beeline failed for {sql_file.name}\n"
            f"STDOUT:\n{result.stdout}\n"
            f"STDERR:\n{result.stderr}\n"
        )
        raise RuntimeError(msg)


def _bash_heredoc_write_command(wsl_path: str, content: str) -> str:
    """
    Build a safe-ish heredoc write command.
    """
    # Use single-quoted heredoc delimiter to prevent bash variable expansion
    # content is passed as-is.
    # We avoid echo -e pitfalls and preserve newlines.
    return f"cat > '{wsl_path}' <<'EOF'\n{content}\nEOF"
