"""Per-symbol streaming feature computation, ASOF LEFT JOIN, and Parquet writer."""

from __future__ import annotations

import gc
import importlib.util
import resource
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO, cast

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from data_layer.aggregate import aggregate
from data_layer.duckdb_util import DEFAULT_MEMORY_LIMIT, DEFAULT_THREADS, _quote_ident, open_duckdb
from data_layer.talib_registry import all_column_names, compute_entry, iter_entries
from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

PARQUET_COMPRESSION = "snappy"
PARQUET_ROW_GROUP_SIZE = 49152  # inside 32k-64k contract window

_CUSTOM_EXEC_ERRS = (
    ArithmeticError,
    AttributeError,
    IndexError,
    KeyError,
    LookupError,
    NameError,
    NotImplementedError,
    RuntimeError,
    TypeError,
    ValueError,
)


class FeatureError(ValueError):
    """Raised when feature computation, custom output validation, or ASOF alignment fails."""

    def __init__(
        self,
        message: str,
        *,
        stage: str = "features",
        feature_name: str | None = None,
        symbol: str | None = None,
    ) -> None:
        super().__init__(message)
        self.stage = stage
        self.feature_name = feature_name
        self.symbol = symbol


@dataclass(frozen=True)
class CustomFeatureSpec:
    """Validated custom feature metadata and source path passed from gates.py."""

    name: str
    timeframe: str
    periods: tuple[int, ...]
    depends_on: tuple[str, ...]
    outputs: tuple[str, ...]
    warmup_bars: int
    note: str
    py_path: Path
    md_path: Path


@dataclass(frozen=True)
class FeaturesResult:
    """Summary of streamed features_5m.parquet and features_1h.parquet outputs."""

    symbols_5m: list[str]
    symbols_1h: list[str]
    rows_5m: int
    rows_1h: int
    cols_5m: int
    cols_1h: int
    features_5m_path: Path
    features_1h_path: Path


def _build_schema(numeric_cols: Sequence[str]) -> pa.Schema:
    return pa.schema(
        [
            pa.field("symbol", pa.string()),
            pa.field("ts", pa.timestamp("us")),
            *(pa.field(col, pa.float64()) for col in numeric_cols),
        ]
    )


def _float64_nullable_array(
    values: np.ndarray,
    *,
    col_name: str,
    symbol: str,
    feature_name: str | None = None,
    stage: str = "features",
) -> pa.Array:
    """Validate float64/non-bool/0-inf and convert NaN (never inf) to SQL NULL."""
    if values.dtype == np.bool_:
        tag = f"custom feature '{feature_name}'" if feature_name else f"column '{col_name}'"
        raise FeatureError(
            f"{tag} returned bool dtype for symbol={symbol}",
            stage=stage,
            feature_name=feature_name,
            symbol=symbol,
        )
    if values.dtype != np.float64:
        tag = f"custom feature '{feature_name}'" if feature_name else f"column '{col_name}'"
        raise FeatureError(
            f"{tag} returned non-float64 dtype {values.dtype} for symbol={symbol}",
            stage=stage,
            feature_name=feature_name,
            symbol=symbol,
        )
    arr = np.ascontiguousarray(values, dtype=np.float64)
    if arr.size > 0 and np.isinf(arr).any():
        tag = f"custom feature '{feature_name}' column '{col_name}'" if feature_name else f"column '{col_name}'"
        raise FeatureError(
            f"{tag} produced inf for symbol={symbol}",
            stage=stage,
            feature_name=feature_name,
            symbol=symbol,
        )
    return pa.array(arr, type=pa.float64(), mask=np.isnan(arr))


def _load_custom_callable(spec: CustomFeatureSpec) -> Callable[[pd.DataFrame], pd.DataFrame]:
    """Load compute(df) from a Gate-1/2-validated custom feature .py file."""
    mod_name = f"_custom_feat_{spec.name}"
    loader = importlib.util.spec_from_file_location(mod_name, spec.py_path)
    if loader is None or loader.loader is None:
        raise FeatureError(
            f"failed to load custom feature '{spec.name}'",
            stage="features",
            feature_name=spec.name,
        )
    module = importlib.util.module_from_spec(loader)
    try:
        loader.loader.exec_module(module)
    except _CUSTOM_EXEC_ERRS as exc:
        raise FeatureError(
            f"custom feature '{spec.name}' load failed: {type(exc).__name__}",
            stage="features",
            feature_name=spec.name,
        ) from None
    fn = getattr(module, "compute", None)
    if not callable(fn):
        raise FeatureError(
            f"custom feature '{spec.name}' does not define callable compute(df)",
            stage="features",
            feature_name=spec.name,
        )
    return cast(Callable[[pd.DataFrame], pd.DataFrame], fn)


def _run_custom_feature(
    spec: CustomFeatureSpec,
    fn: Callable[[pd.DataFrame], pd.DataFrame],
    col_arrays: dict[str, np.ndarray],
    n_rows: int,
    symbol: str,
) -> dict[str, np.ndarray]:
    """Execute one custom feature on its declared depends_on slice and validate output."""
    if n_rows == 0:
        return {out_col: np.array([], dtype=np.float64) for out_col in spec.outputs}
    valid_mask = np.ones(n_rows, dtype=bool)
    for dep in spec.depends_on:
        dep_arr = np.ascontiguousarray(col_arrays[dep], dtype=np.float64)
        valid_mask &= ~np.isnan(dep_arr)
    if not valid_mask.any():
        return {out_col: np.full(n_rows, np.nan, dtype=np.float64) for out_col in spec.outputs}
    start = int(np.flatnonzero(valid_mask)[0])
    m = n_rows - start
    idx = pd.RangeIndex(m)
    inp_data = {dep: np.ascontiguousarray(col_arrays[dep][start:], dtype=np.float64).copy() for dep in spec.depends_on}
    inp_df = pd.DataFrame(inp_data, index=idx)
    try:
        out = fn(inp_df)
    except _CUSTOM_EXEC_ERRS as exc:
        raise FeatureError(
            f"custom feature '{spec.name}' raised {type(exc).__name__} for symbol={symbol}",
            stage="features",
            feature_name=spec.name,
            symbol=symbol,
        ) from None
    if not isinstance(out, pd.DataFrame):
        raise FeatureError(
            f"custom feature '{spec.name}' must return a DataFrame for symbol={symbol}",
            stage="features",
            feature_name=spec.name,
            symbol=symbol,
        )
    if list(out.columns) != list(spec.outputs):
        raise FeatureError(
            f"custom feature '{spec.name}' output columns mismatch for symbol={symbol}",
            stage="features",
            feature_name=spec.name,
            symbol=symbol,
        )
    if len(out) != m or not out.index.equals(idx):
        raise FeatureError(
            f"custom feature '{spec.name}' output index misaligned for symbol={symbol}",
            stage="features",
            feature_name=spec.name,
            symbol=symbol,
        )
    result: dict[str, np.ndarray] = {}
    for out_col in spec.outputs:
        series = out[out_col]
        if pd.api.types.is_bool_dtype(series.dtype):
            raise FeatureError(
                f"custom feature '{spec.name}' column '{out_col}' returned bool dtype for symbol={symbol}",
                stage="features",
                feature_name=spec.name,
                symbol=symbol,
            )
        if series.dtype != np.float64:
            raise FeatureError(
                f"custom feature '{spec.name}' column '{out_col}' returned {series.dtype} (expected float64) "
                f"for symbol={symbol}",
                stage="features",
                feature_name=spec.name,
                symbol=symbol,
            )
        arr = np.ascontiguousarray(series.to_numpy(dtype=np.float64), dtype=np.float64)
        if np.isinf(arr).any():
            raise FeatureError(
                f"custom feature '{spec.name}' column '{out_col}' produced inf for symbol={symbol}",
                stage="features",
                feature_name=spec.name,
                symbol=symbol,
            )
        full_arr = np.full(n_rows, np.nan, dtype=np.float64)
        full_arr[start:] = arr
        result[out_col] = full_arr
    return result


def _compute_base_and_talib(
    base_table: pa.Table,
    symbol: str,
) -> tuple[pa.Array, pa.Array, dict[str, np.ndarray]]:
    """Extract aligned symbol/ts arrays and compute all registered TA-Lib columns."""
    n = base_table.num_rows
    sym_arr = pa.array([symbol] * n, type=pa.string())
    ts_arr = base_table.column("ts").combine_chunks().cast(pa.timestamp("us"))
    cols: dict[str, np.ndarray] = {}
    for col in BASE_NUMERIC_COLUMNS:
        raw = base_table.column(col).combine_chunks().to_numpy(zero_copy_only=False)
        cols[col] = np.ascontiguousarray(raw, dtype=np.float64)

    ta_inputs = {
        "open": cols["mid_open"],
        "high": cols["mid_high"],
        "low": cols["mid_low"],
        "close": cols["mid_close"],
        "real": cols["mid_close"],
        "volume": cols["volume"],
    }
    for entry in iter_entries():
        out_map = compute_entry(entry, ta_inputs)
        for col_name, arr in out_map.items():
            if arr.dtype != np.float64:
                raise FeatureError(
                    f"column '{col_name}' returned {arr.dtype} for symbol={symbol}",
                    stage="features",
                    symbol=symbol,
                )
            if arr.size > 0 and np.isinf(arr).any():
                raise FeatureError(
                    f"column '{col_name}' produced inf for symbol={symbol}",
                    stage="features",
                    symbol=symbol,
                )
            cols[col_name] = np.ascontiguousarray(arr, dtype=np.float64)
    return sym_arr, ts_arr, cols


def _build_aligned_table(
    sym_arr: pa.Array,
    ts_arr: pa.Array,
    numeric_cols: Sequence[str],
    col_arrays: dict[str, np.ndarray],
    schema: pa.Schema,
    symbol: str,
    custom_owner: dict[str, str] | None = None,
    stage: str = "features",
) -> pa.Table:
    """Build schema-aligned Arrow table with explicit NaN -> SQL NULL masking."""
    n = len(sym_arr)
    if n == 0:
        return pa.Table.from_pylist([], schema=schema)
    owner = custom_owner or {}
    arrays: list[pa.Array] = [sym_arr, ts_arr]
    for col in numeric_cols:
        arrays.append(
            _float64_nullable_array(
                col_arrays[col],
                col_name=col,
                symbol=symbol,
                feature_name=owner.get(col),
                stage=stage,
            )
        )
    return pa.Table.from_arrays(arrays, schema=schema)


def _asof_join_symbol(
    mem_5m: pa.Table,
    mem_1h_feats: pa.Table,
    h1_feat_cols: Sequence[str],
    *,
    memory_limit: str,
    threads: int,
    temp_directory: Path | str | None,
) -> pa.Table:
    """Join one symbol's 5m frame with closed 1h feature columns in memory (ORDER BY m.ts)."""
    if h1_feat_cols:
        select_h = ", ".join(
            f"h.{_quote_ident(col)} AS {_quote_ident(f'{col}_1h')}" for col in h1_feat_cols
        )
        select_clause = f"m.*, {select_h}"
    else:
        select_clause = "m.*"
    sql = (
        f"SELECT {select_clause} "
        "FROM mem_5m m "
        "ASOF LEFT JOIN mem_1h_feats h "
        "ON m.symbol = h.symbol "
        "AND (m.ts + INTERVAL '5 minutes') >= (h.ts + INTERVAL '1 hour') "
        "ORDER BY m.ts"
    )
    try:
        with open_duckdb(memory_limit=memory_limit, threads=threads, temp_directory=temp_directory) as con:
            con.register("mem_5m", mem_5m)
            con.register("mem_1h_feats", mem_1h_feats)
            joined: pa.Table = con.sql(sql).to_arrow_table()
    except duckdb.Error as exc:
        raise FeatureError(f"ASOF LEFT JOIN failed: {exc}", stage="asof") from None
    return joined


def _log_progress(stream: TextIO | None, symbol: str, rows_5m: int, rows_1h: int, elapsed: float) -> None:
    if stream is None:
        return
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    stream.write(
        f"[features] symbol={symbol} rows_5m={rows_5m} rows_1h={rows_1h} "
        f"elapsed={elapsed:.2f}s rss_kb={rss_kb}\n"
    )
    stream.flush()


def build_features(
    raw_files: Sequence[Path | str],
    symbols: Sequence[str],
    *,
    wide_parquet_dir: Path | str,
    custom_features: Sequence[CustomFeatureSpec] = (),
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
    temp_directory: Path | str | None = None,
    progress_stream: TextIO | None = None,
    write_tmp: bool = False,
) -> FeaturesResult:
    """Stream per-symbol 5m/1h features and ASOF LEFT JOIN directly to Parquet."""
    out_dir = Path(wide_parquet_dir)
    if out_dir.is_symlink():
        raise FeatureError("wide_parquet_dir must not be a symlink", stage="features")
    out_dir.mkdir(parents=True, exist_ok=True)
    features_5m_path = out_dir / ("features_5m.parquet.tmp" if write_tmp else "features_5m.parquet")
    features_1h_path = out_dir / ("features_1h.parquet.tmp" if write_tmp else "features_1h.parquet")
    for p in (features_5m_path, features_1h_path):
        if p.is_symlink():
            raise FeatureError(f"{p.name} must not be a symlink", stage="features")

    talib_cols = all_column_names()
    custom_5m = [cf for cf in custom_features if cf.timeframe == "5m"]
    custom_1h = [cf for cf in custom_features if cf.timeframe == "1h"]
    custom_5m_cols = [out for cf in custom_5m for out in cf.outputs]
    custom_1h_cols = [out for cf in custom_1h for out in cf.outputs]
    custom_owner_5m = {out: cf.name for cf in custom_5m for out in cf.outputs}
    custom_owner_1h = {out: cf.name for cf in custom_1h for out in cf.outputs}

    h1_feat_cols = [*talib_cols, *custom_1h_cols]
    h1_numeric_cols = [*BASE_NUMERIC_COLUMNS, *h1_feat_cols]
    m5_base_talib_cols = [*BASE_NUMERIC_COLUMNS, *talib_cols]
    h1_suffix_cols = [f"{col}_1h" for col in h1_feat_cols]
    m5_numeric_cols = [*m5_base_talib_cols, *h1_suffix_cols, *custom_5m_cols]

    schema_1h = _build_schema(h1_numeric_cols)
    schema_5m = _build_schema(m5_numeric_cols)
    schema_5m_base_talib = _build_schema(m5_base_talib_cols)
    schema_1h_feats = _build_schema(h1_feat_cols)

    callables_1h = {cf.name: _load_custom_callable(cf) for cf in custom_1h}
    callables_5m = {cf.name: _load_custom_callable(cf) for cf in custom_5m}

    symbols_5m: list[str] = []
    symbols_1h: list[str] = []
    total_rows_5m = 0
    total_rows_1h = 0

    writer_1h: pq.ParquetWriter | None = None
    writer_5m: pq.ParquetWriter | None = None
    succeeded = False
    try:
        writer_1h = pq.ParquetWriter(
            features_1h_path,
            schema_1h,
            compression=PARQUET_COMPRESSION,
        )
        writer_5m = pq.ParquetWriter(
            features_5m_path,
            schema_5m,
            compression=PARQUET_COMPRESSION,
        )
        for sym in sorted(symbols):
            t0 = time.monotonic()
            base_1h = aggregate(
                raw_files,
                "1h",
                symbol=sym,
                memory_limit=memory_limit,
                threads=threads,
                temp_directory=temp_directory,
            )
            sym_1h, ts_1h, cols_1h = _compute_base_and_talib(base_1h, sym)
            n_1h = len(sym_1h)
            del base_1h
            for cf in custom_1h:
                out_map = _run_custom_feature(cf, callables_1h[cf.name], cols_1h, n_1h, sym)
                cols_1h.update(out_map)

            table_1h = _build_aligned_table(
                sym_1h, ts_1h, h1_numeric_cols, cols_1h, schema_1h, sym, custom_owner_1h
            )
            if table_1h.num_rows > 0:
                writer_1h.write_table(table_1h, row_group_size=PARQUET_ROW_GROUP_SIZE)
                symbols_1h.append(sym)
                total_rows_1h += table_1h.num_rows
            del table_1h

            mem_1h_feats = _build_aligned_table(
                sym_1h, ts_1h, h1_feat_cols, cols_1h, schema_1h_feats, sym, custom_owner_1h
            )
            del sym_1h, ts_1h, cols_1h

            base_5m = aggregate(
                raw_files,
                "5m",
                symbol=sym,
                memory_limit=memory_limit,
                threads=threads,
                temp_directory=temp_directory,
            )
            sym_5m, ts_5m, cols_5m = _compute_base_and_talib(base_5m, sym)
            n_5m = len(sym_5m)
            del base_5m

            mem_5m = _build_aligned_table(
                sym_5m, ts_5m, m5_base_talib_cols, cols_5m, schema_5m_base_talib, sym
            )
            del cols_5m

            joined = _asof_join_symbol(
                mem_5m,
                mem_1h_feats,
                h1_feat_cols,
                memory_limit=memory_limit,
                threads=threads,
                temp_directory=temp_directory,
            )
            del mem_5m, mem_1h_feats

            joined_sym = joined.column("symbol").combine_chunks().cast(pa.string())
            joined_ts = joined.column("ts").combine_chunks().cast(pa.timestamp("us"))
            joined_cols: dict[str, np.ndarray] = {}
            for col in (*m5_base_talib_cols, *h1_suffix_cols):
                arr = joined.column(col).combine_chunks().to_numpy(zero_copy_only=False)
                joined_cols[col] = np.ascontiguousarray(arr, dtype=np.float64)
            del joined

            # 5m custom features run AFTER ASOF LEFT JOIN so *_1h dependencies are available
            for cf in custom_5m:
                out_map = _run_custom_feature(cf, callables_5m[cf.name], joined_cols, n_5m, sym)
                joined_cols.update(out_map)

            table_5m = _build_aligned_table(
                joined_sym,
                joined_ts,
                m5_numeric_cols,
                joined_cols,
                schema_5m,
                sym,
                custom_owner_5m,
                stage="asof",
            )
            if table_5m.num_rows > 0:
                writer_5m.write_table(table_5m, row_group_size=PARQUET_ROW_GROUP_SIZE)
                symbols_5m.append(sym)
                total_rows_5m += table_5m.num_rows

            del joined_sym, joined_ts, joined_cols, sym_5m, ts_5m, table_5m
            gc.collect()
            _log_progress(progress_stream, sym, n_5m, n_1h, time.monotonic() - t0)
        succeeded = True
    finally:
        if writer_1h is not None:
            writer_1h.close()
        if writer_5m is not None:
            writer_5m.close()
        if not succeeded and write_tmp:
            for tmp_path in (features_1h_path, features_5m_path):
                if not tmp_path.is_symlink():
                    tmp_path.unlink(missing_ok=True)

    return FeaturesResult(
        symbols_5m=symbols_5m,
        symbols_1h=symbols_1h,
        rows_5m=total_rows_5m,
        rows_1h=total_rows_1h,
        cols_5m=len(schema_5m.names),
        cols_1h=len(schema_1h.names),
        features_5m_path=features_5m_path,
        features_1h_path=features_1h_path,
    )
