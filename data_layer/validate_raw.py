"""Per-file and cross-file validation for raw 1m Parquet files."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from data_layer.duckdb_util import DEFAULT_MEMORY_LIMIT, DEFAULT_THREADS, _quote_ident, _quote_literal, open_duckdb

KEY_COLUMNS: tuple[str, ...] = ("symbol", "ts")
PRICE_SIDES: tuple[str, ...] = ("bid", "ask", "mid")
PRICE_COLUMNS: tuple[str, ...] = (
    "bid_open",
    "bid_high",
    "bid_low",
    "bid_close",
    "ask_open",
    "ask_high",
    "ask_low",
    "ask_close",
    "mid_open",
    "mid_high",
    "mid_low",
    "mid_close",
)
BASE_NUMERIC_COLUMNS: tuple[str, ...] = (*PRICE_COLUMNS, "volume")
BASE_COLUMNS: tuple[str, ...] = (*KEY_COLUMNS, *BASE_NUMERIC_COLUMNS)
BASE_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("symbol", pa.string()),
        pa.field("ts", pa.timestamp("us")),
        *(pa.field(col, pa.float64()) for col in BASE_NUMERIC_COLUMNS),
    ]
)

SYMBOL_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_UTC_TZ_NAMES = frozenset({"UTC", "Z", "+00:00", "+0000", "ETC/UTC"})
_ALLOWED_TS_UNITS = frozenset({"s", "ms", "us", "ns"})
_EXPECTED_COLUMN_SET = frozenset(BASE_COLUMNS)


class RawValidationError(ValueError):
    """Raised when any raw 1m Parquet file violates schema or data integrity rules."""


class SymbolFingerprint(NamedTuple):
    """Logical fingerprint tuple (symbol, rows, min_ts, max_ts) for build_id."""

    symbol: str
    rows: int
    min_ts: datetime
    max_ts: datetime


@dataclass(frozen=True)
class ValidationResult:
    """Validated raw dataset summary returned to build.py."""

    fingerprints: list[SymbolFingerprint]
    warnings: list[dict[str, object]]
    total_rows: int
    symbols: list[str]


@dataclass(frozen=True)
class _FileSymbolRange:
    file_name: str
    rows: int
    min_ts: datetime
    max_ts: datetime
    vol_warn_count: int


def _check_ns_timestamps(path: Path) -> None:
    """Reject null or sub-microsecond timestamp[ns] values before lossless cast to us."""
    pf = pq.ParquetFile(path)
    for batch in pf.iter_batches(columns=["ts"]):
        col = batch.column(0)
        if col.null_count > 0:
            raise RawValidationError(f"{path.name}: ts column contains null value(s)")
        if len(col) == 0:
            continue
        rem = pc.remainder(col.cast(pa.int64()), 1000)
        if bool(pc.any(pc.not_equal(rem, 0)).as_py()):
            raise RawValidationError(f"{path.name}: timestamp[ns] has sub-microsecond remainder")


def validate_file_schema(path: Path) -> pa.Schema:
    """Validate a single raw Parquet file schema without union_by_name."""
    if path.is_symlink():
        raise RawValidationError(f"{path.name}: raw Parquet path must not be a symlink")
    if not path.is_file():
        raise RawValidationError(f"{path.name}: raw Parquet file does not exist")

    try:
        schema = pq.read_schema(path)
    except (OSError, pa.ArrowException):
        raise RawValidationError(f"{path.name}: failed to read Parquet schema") from None

    names = set(schema.names)
    if names != _EXPECTED_COLUMN_SET:
        missing = sorted(_EXPECTED_COLUMN_SET - names)
        extra = sorted(names - _EXPECTED_COLUMN_SET)
        raise RawValidationError(f"{path.name}: column mismatch (missing={missing}, extra={extra})")

    sym_type = schema.field("symbol").type
    if not (pa.types.is_string(sym_type) or pa.types.is_large_string(sym_type)):
        raise RawValidationError(f"{path.name}: symbol column must be string")

    ts_type = schema.field("ts").type
    if not pa.types.is_timestamp(ts_type):
        raise RawValidationError(f"{path.name}: ts column must be a timestamp type")
    if ts_type.unit not in _ALLOWED_TS_UNITS:
        raise RawValidationError(f"{path.name}: unsupported timestamp unit {ts_type.unit!r}")
    if ts_type.tz is not None and ts_type.tz.upper() not in _UTC_TZ_NAMES:
        raise RawValidationError(f"{path.name}: ts timezone must be UTC, got {ts_type.tz!r}")
    if ts_type.unit == "ns":
        _check_ns_timestamps(path)

    for col in BASE_NUMERIC_COLUMNS:
        col_type = schema.field(col).type
        if not pa.types.is_float64(col_type):
            raise RawValidationError(f"{path.name}: column {col} must be float64")

    return schema


def _price_valid_sql() -> str:
    clauses: list[str] = []
    for col in PRICE_COLUMNS:
        q = _quote_ident(col)
        clauses.append(f"({q} IS NOT NULL AND isfinite({q}) AND {q} > 0.0)")
    clauses.append("(ask_open >= bid_open)")
    clauses.append("(ask_close >= bid_close)")
    for side in PRICE_SIDES:
        h = _quote_ident(f"{side}_high")
        lo = _quote_ident(f"{side}_low")
        op = _quote_ident(f"{side}_open")
        cl = _quote_ident(f"{side}_close")
        clauses.append(f"({h} >= GREATEST({op}, {cl}) AND {lo} <= LEAST({op}, {cl}))")
    return " AND ".join(clauses)


def validate_raw(
    raw_files: Sequence[Path | str],
    *,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
    temp_directory: Path | str | None = None,
) -> ValidationResult:
    """Validate all raw 1m Parquet files individually and across file boundaries.

    Never uses union_by_name and never echoes price or timestamp values on failure.
    """
    paths = sorted((Path(p) for p in raw_files), key=lambda p: p.name)
    if not paths:
        return ValidationResult(fingerprints=[], warnings=[], total_rows=0, symbols=[])

    for path in paths:
        validate_file_schema(path)

    price_valid_expr = _price_valid_sql()
    vol_norm_expr = "CASE WHEN isnan(volume) THEN NULL ELSE volume END"
    by_symbol: dict[str, list[_FileSymbolRange]] = defaultdict(list)

    with open_duckdb(memory_limit=memory_limit, threads=threads, temp_directory=temp_directory) as con:
        for path in paths:
            q_path = _quote_literal(str(path.resolve()))
            src = f"read_parquet({q_path}, file_row_number=true)"

            null_row = con.execute(
                f"SELECT COUNT(*) FROM {src} WHERE symbol IS NULL OR ts IS NULL"
            ).fetchone()
            null_cnt = int(null_row[0]) if null_row is not None else 0
            if null_cnt > 0:
                raise RawValidationError(f"{path.name}: {null_cnt} row(s) with null symbol or ts")

            sym_rows = con.execute(f"SELECT DISTINCT symbol FROM {src} ORDER BY symbol").fetchall()
            for (sym,) in sym_rows:
                if not isinstance(sym, str) or SYMBOL_RE.fullmatch(sym) is None:
                    raise RawValidationError(f"{path.name}: invalid symbol format")

            bad_order = con.execute(
                f"""
                SELECT symbol, file_row_number
                FROM (
                    SELECT
                        symbol,
                        file_row_number,
                        CAST(ts AS TIMESTAMP) AS ts_norm,
                        LAG(CAST(ts AS TIMESTAMP)) OVER (
                            PARTITION BY symbol ORDER BY file_row_number
                        ) AS prev_ts
                    FROM {src}
                ) t
                WHERE prev_ts IS NOT NULL AND ts_norm <= prev_ts
                ORDER BY file_row_number
                LIMIT 1
                """
            ).fetchone()
            if bad_order is not None:
                bad_sym, bad_row_num = bad_order
                raise RawValidationError(
                    f"{path.name}: non-increasing or duplicate ts for symbol={bad_sym} at row_number={bad_row_num}"
                )

            price_row = con.execute(
                f"SELECT COUNT(*) FROM {src} WHERE NOT ({price_valid_expr})"
            ).fetchone()
            bad_prices = int(price_row[0]) if price_row is not None else 0
            if bad_prices > 0:
                raise RawValidationError(f"{path.name}: {bad_prices} invalid price/OHLC/spread row(s)")

            vol_row = con.execute(
                f"""
                SELECT COUNT(*)
                FROM (SELECT {vol_norm_expr} AS volume_norm FROM {src}) t
                WHERE NOT (volume_norm IS NULL OR (isfinite(volume_norm) AND volume_norm >= 0.0))
                """
            ).fetchone()
            bad_vols = int(vol_row[0]) if vol_row is not None else 0
            if bad_vols > 0:
                raise RawValidationError(f"{path.name}: {bad_vols} invalid volume row(s)")

            stats = con.execute(
                f"""
                SELECT
                    symbol,
                    COUNT(*) AS row_count,
                    MIN(ts_norm) AS min_ts,
                    MAX(ts_norm) AS max_ts,
                    SUM(
                        CASE
                            WHEN volume_norm IS NULL
                              OR (
                                  volume_norm = 0.0
                                  AND (
                                      bid_high != bid_low
                                      OR bid_close != bid_open
                                      OR mid_high != mid_low
                                      OR mid_close != mid_open
                                  )
                              )
                            THEN 1
                            ELSE 0
                        END
                    ) AS vol_warn_count
                FROM (
                    SELECT
                        symbol,
                        CAST(ts AS TIMESTAMP) AS ts_norm,
                        bid_open, bid_high, bid_low, bid_close,
                        mid_open, mid_high, mid_low, mid_close,
                        {vol_norm_expr} AS volume_norm
                    FROM {src}
                ) t
                GROUP BY symbol
                ORDER BY symbol
                """
            ).fetchall()

            for sym, row_count, min_ts, max_ts, vol_warn_count in stats:
                by_symbol[str(sym)].append(
                    _FileSymbolRange(
                        file_name=path.name,
                        rows=int(row_count),
                        min_ts=min_ts,
                        max_ts=max_ts,
                        vol_warn_count=int(vol_warn_count),
                    )
                )

    fingerprints: list[SymbolFingerprint] = []
    warnings: list[dict[str, object]] = []
    total_rows = 0

    for sym in sorted(by_symbol.keys()):
        entries = sorted(by_symbol[sym], key=lambda e: (e.min_ts, e.max_ts, e.file_name))
        prev_max: datetime | None = None
        prev_name = ""
        sym_rows_total = 0
        sym_warn_total = 0
        for entry in entries:
            if prev_max is not None and entry.min_ts <= prev_max:
                raise RawValidationError(
                    f"cross-file overlap or duplicate (symbol, ts) for symbol={sym} "
                    f"between {prev_name} and {entry.file_name}"
                )
            prev_max = entry.max_ts
            prev_name = entry.file_name
            sym_rows_total += entry.rows
            sym_warn_total += entry.vol_warn_count

        fingerprints.append(
            SymbolFingerprint(
                symbol=sym,
                rows=sym_rows_total,
                min_ts=entries[0].min_ts,
                max_ts=entries[-1].max_ts,
            )
        )
        total_rows += sym_rows_total
        if sym_warn_total > 0:
            warnings.append(
                {
                    "symbol": sym,
                    "code": "volume_null_or_zero_with_move",
                    "count": sym_warn_total,
                }
            )

    return ValidationResult(
        fingerprints=fingerprints,
        warnings=warnings,
        total_rows=total_rows,
        symbols=[fp.symbol for fp in fingerprints],
    )
