"""Minimal DuckDB connection helper and SQL quoting utilities for Layer 1."""

from __future__ import annotations

from pathlib import Path

import duckdb

DEFAULT_MEMORY_LIMIT = "24GB"
DEFAULT_THREADS = 4


def _quote_ident(name: str) -> str:
    """Double-quote a SQL identifier for DuckDB."""
    if "\x00" in name:
        raise ValueError("SQL identifier must not contain NUL byte")
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    """Single-quote a SQL string literal for DuckDB (backslashes are not escapes)."""
    if "\x00" in value:
        raise ValueError("SQL literal must not contain NUL byte")
    return "'" + value.replace("'", "''") + "'"


def open_duckdb(
    database: str | Path = ":memory:",
    *,
    read_only: bool = False,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
    temp_directory: Path | str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection locked to UTC with explicit resource limits."""
    if isinstance(threads, bool) or not isinstance(threads, int) or threads < 1:
        raise ValueError("threads must be a positive integer")
    db_arg = ":memory:" if database == ":memory:" else str(Path(database).resolve())
    con = duckdb.connect(db_arg, read_only=read_only)
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"SET memory_limit = {_quote_literal(memory_limit)}")
        con.execute(f"SET threads = {threads}")
        if temp_directory is not None:
            tmp_dir = Path(temp_directory).resolve()
            tmp_dir.mkdir(parents=True, exist_ok=True)
            con.execute(f"SET temp_directory = {_quote_literal(str(tmp_dir))}")
    except BaseException:
        con.close()
        raise
    return con
