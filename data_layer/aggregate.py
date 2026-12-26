"""Deterministic 1m -> 5m / 1h aggregation using DuckDB arg_min/arg_max."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

import pyarrow as pa

from data_layer.duckdb_util import DEFAULT_MEMORY_LIMIT, DEFAULT_THREADS, _quote_literal, open_duckdb
from data_layer.validate_raw import (
    BASE_ARROW_SCHEMA,
    BASE_NUMERIC_COLUMNS,
    PRICE_SIDES,
    validate_file_schema,
)

TIMEFRAME_MINUTES: dict[str, int] = {
    "5m": 5,
    "1h": 60,
}


def _empty_base_table() -> pa.Table:
    return pa.Table.from_pylist([], schema=BASE_ARROW_SCHEMA)


def _normalize_arrow_table(table: pa.Table) -> pa.Table:
    """Enforce exact BASE_ARROW_SCHEMA with naive timestamp[us], string symbol, float64 numerics, no metadata."""
    if table.num_rows == 0:
        return _empty_base_table()

    arrays: dict[str, pa.Array] = {
        "symbol": table.column("symbol").combine_chunks().cast(pa.string()),
        "ts": table.column("ts").combine_chunks().cast(pa.timestamp("us")),
    }
    for col in BASE_NUMERIC_COLUMNS:
        arrays[col] = table.column(col).combine_chunks().cast(pa.float64())
    return pa.Table.from_pydict(arrays, schema=BASE_ARROW_SCHEMA)


def aggregate(
    raw_files: Sequence[Path | str],
    timeframe: str,
    *,
    symbol: str | None = None,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
    temp_directory: Path | str | None = None,
) -> pa.Table:
    """Aggregate raw 1m Parquet files into complete UTC 5m or 1h bars.

    Validates each file schema individually (never union_by_name), pushes down an
    optional parameterized symbol filter, normalizes volume=NaN to SQL NULL before
    ordered SUM(double), aggregates original mid_* directly via arg_min/arg_max,
    and trims each symbol's trailing incomplete bucket.
    """
    period_min = TIMEFRAME_MINUTES.get(timeframe)
    if period_min is None:
        raise ValueError(f"unsupported timeframe: {timeframe!r}")

    paths = sorted((Path(p) for p in raw_files), key=lambda p: p.name)
    if not paths:
        return _empty_base_table()

    for path in paths:
        validate_file_schema(path)

    period_us = period_min * 60 * 1_000_000
    where_clause = " WHERE symbol = ?" if symbol is not None else ""
    params: list[object] = [symbol] * len(paths) if symbol is not None else []

    union_branches = [
        f"""
        SELECT
            symbol,
            CAST(ts AS TIMESTAMP) AS ts,
            bid_open, bid_high, bid_low, bid_close,
            ask_open, ask_high, ask_low, ask_close,
            mid_open, mid_high, mid_low, mid_close,
            CASE WHEN isnan(volume) THEN NULL ELSE volume END AS volume
        FROM read_parquet({_quote_literal(str(p.resolve()))}){where_clause}
        """
        for p in paths
    ]
    union_sql = " UNION ALL ".join(union_branches)

    agg_exprs: list[str] = []
    for side in PRICE_SIDES:
        agg_exprs.append(f"arg_min({side}_open, ts) AS {side}_open")
        agg_exprs.append(f"max({side}_high) AS {side}_high")
        agg_exprs.append(f"min({side}_low) AS {side}_low")
        agg_exprs.append(f"arg_max({side}_close, ts) AS {side}_close")
    agg_exprs.append("COALESCE(SUM(volume ORDER BY ts), 0.0) AS volume")
    agg_sql = ",\n            ".join(agg_exprs)

    sql = f"""
    WITH raw_union AS (
        {union_sql}
    ),
    normalized AS (
        SELECT *
        FROM raw_union
        ORDER BY symbol, ts
    ),
    symbol_max AS (
        SELECT symbol, max(ts) AS max_ts
        FROM normalized
        GROUP BY symbol
    ),
    bars AS (
        SELECT
            symbol,
            make_timestamp((epoch_us(ts) // {period_us}) * {period_us}) AS bucket_ts,
            {agg_sql}
        FROM normalized
        GROUP BY symbol, bucket_ts
    )
    SELECT
        b.symbol,
        b.bucket_ts AS ts,
        b.bid_open, b.bid_high, b.bid_low, b.bid_close,
        b.ask_open, b.ask_high, b.ask_low, b.ask_close,
        b.mid_open, b.mid_high, b.mid_low, b.mid_close,
        b.volume
    FROM bars b
    JOIN symbol_max s ON b.symbol = s.symbol
    WHERE b.bucket_ts + INTERVAL '{period_min} minutes' <= s.max_ts + INTERVAL '1 minute'
    ORDER BY b.symbol, b.bucket_ts
    """

    with open_duckdb(memory_limit=memory_limit, threads=threads, temp_directory=temp_directory) as con:
        arrow_table: pa.Table = (
            con.sql(sql, params=params).to_arrow_table()
            if params
            else con.sql(sql).to_arrow_table()
        )
    return _normalize_arrow_table(arrow_table)
