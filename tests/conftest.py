from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest

from data_layer.constants import TRAIN_START

REPO_ROOT = Path(__file__).resolve().parent.parent

CORE_ASSET_DIRS: tuple[str, ...] = (
    "_drafts",
    "custom_features",
    "strategies",
    "reports",
)
CORE_ASSET_FILES: tuple[str, ...] = (
    "trials.jsonl",
    "notes.jsonl",
    "catalog.yaml",
)


def assert_isolated_path(path: Path | str, allowed_root: Path) -> Path:
    """Reject any path that resolves outside allowed_root (RealHomeInTests)."""
    candidate = Path(path).expanduser().resolve()
    root = allowed_root.resolve()
    if not candidate.is_relative_to(root):
        raise RuntimeError(f"RealHomeInTests: path escapes isolated test root: {candidate}")
    return candidate


def guard_quant_config(config_env: str | None, allowed_root: Path) -> None:
    """Reject QUANT_CONFIG values pointing outside allowed_root."""
    if not config_env:
        return
    assert_isolated_path(config_env, allowed_root)


def _snapshot_core_assets(repo_root: Path) -> dict[str, tuple[object, ...]]:
    """Read-only metadata snapshot of strategy_search/ 7 core assets (no content reads)."""
    base = repo_root / "strategy_search"
    snap: dict[str, tuple[object, ...]] = {}
    for name in CORE_ASSET_DIRS:
        d = base / name
        if not d.exists():
            snap[f"dir:{name}"] = (False,)
            continue
        entries: list[tuple[str, bool, int, int]] = []
        for entry in sorted(d.iterdir(), key=lambda p: p.name):
            if entry.name == ".gitkeep":
                continue
            st = entry.lstat()
            entries.append((entry.name, entry.is_symlink(), st.st_size, st.st_mtime_ns))
        snap[f"dir:{name}"] = (True, tuple(entries))
    for name in CORE_ASSET_FILES:
        f = base / name
        if not f.exists() and not f.is_symlink():
            snap[f"file:{name}"] = (False,)
            continue
        st = f.lstat()
        snap[f"file:{name}"] = (True, f.is_symlink(), st.st_size, st.st_mtime_ns)
    return snap


@pytest.fixture(scope="session", autouse=True)
def _real_home_and_asset_guard(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    """Enforce QUANT_CONFIG isolation and verify strategy_search core assets stay untouched."""
    base_tmp = tmp_path_factory.getbasetemp()
    guard_quant_config(os.environ.get("QUANT_CONFIG"), base_tmp)
    before = _snapshot_core_assets(REPO_ROOT)
    yield
    guard_quant_config(os.environ.get("QUANT_CONFIG"), base_tmp)
    after = _snapshot_core_assets(REPO_ROOT)
    assert after == before, "RealHomeInTests: strategy_search core assets changed during pytest session"


_PRICE_SIDES: tuple[str, ...] = ("bid", "ask", "mid")
_RAW_NUMERIC_COLS: tuple[str, ...] = (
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
    "volume",
)


def _parse_utc_naive(value: str | datetime) -> datetime:
    if isinstance(value, str):
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        dt = value
    if dt.tzinfo is not None:
        return dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def make_raw_1m(
    symbols: Sequence[str] = ("EUR_USD",),
    *,
    start: str | datetime | None = None,
    end: str | datetime | None = None,
    n_minutes: int | None = None,
    timestamps: Sequence[str | datetime] | None = None,
    base_price: float = 1.1000,
    spread: float = 0.0002,
    mid_offset: float = 0.0,
    volume: float = 10.0,
    flat: bool = False,
    seed: int = 20200701,
    ts_unit: str = "us",
    ts_tz: str | None = None,
) -> pa.Table:
    """Build a synthetic 1m Arrow table aligned with the Stage -1 raw Parquet schema.

    Default range provides 144 full 1h bars (>=120) and 1,728 full 5m bars (>=240)
    before TRAIN_START, plus post-TRAIN_START bars.
    """
    if timestamps is not None:
        ts_list = [_parse_utc_naive(t) for t in timestamps]
    else:
        train_dt = _parse_utc_naive(TRAIN_START)
        start_dt = _parse_utc_naive(start) if start is not None else train_dt - timedelta(days=6)
        if n_minutes is not None:
            count = n_minutes
        elif end is not None:
            end_dt = _parse_utc_naive(end)
            count = int((end_dt - start_dt).total_seconds() // 60)
        else:
            end_dt = train_dt + timedelta(hours=2)
            count = int((end_dt - start_dt).total_seconds() // 60)
        if count < 0:
            raise ValueError("count must be non-negative")
        ts_list = [start_dt + timedelta(minutes=i) for i in range(count)]

    if ts_tz is not None:
        ts_vals: list[datetime] = [dt.replace(tzinfo=UTC) for dt in ts_list]
    else:
        ts_vals = ts_list

    ts_type = pa.timestamp(ts_unit, tz=ts_tz)
    schema = pa.schema(
        [
            pa.field("symbol", pa.string()),
            pa.field("ts", ts_type),
            *(pa.field(col, pa.float64()) for col in _RAW_NUMERIC_COLS),
        ]
    )

    n = len(ts_vals)
    if n == 0 or len(symbols) == 0:
        return pa.Table.from_pylist([], schema=schema)

    rng = np.random.default_rng(seed)
    all_symbols: list[str] = []
    all_ts: list[datetime] = []
    cols: dict[str, list[np.ndarray]] = {c: [] for c in _RAW_NUMERIC_COLS}

    for idx, sym in enumerate(symbols):
        all_symbols.extend([sym] * n)
        all_ts.extend(ts_vals)
        sym_base = base_price * (1.0 + 0.05 * idx)
        if flat:
            bid_open = np.full(n, sym_base, dtype=np.float64)
            bid_high = np.full(n, sym_base, dtype=np.float64)
            bid_low = np.full(n, sym_base, dtype=np.float64)
            bid_close = np.full(n, sym_base, dtype=np.float64)
        else:
            steps = rng.normal(0.0, 0.0001, size=n).astype(np.float64)
            walk = np.zeros(n, dtype=np.float64)
            for i in range(1, n):
                walk[i] = walk[i - 1] + steps[i]
            bid_open = np.maximum(sym_base + walk, 1e-4)
            deltas = rng.normal(0.0, 0.00008, size=n).astype(np.float64)
            bid_close = np.maximum(bid_open + deltas, 1e-4)
            wick_up = np.abs(rng.normal(0.0, 0.00005, size=n)).astype(np.float64)
            wick_dn = np.abs(rng.normal(0.0, 0.00005, size=n)).astype(np.float64)
            bid_high = np.maximum(bid_open, bid_close) + wick_up
            bid_low = np.maximum(np.minimum(bid_open, bid_close) - wick_dn, 1e-4)

        ask_open = bid_open + spread
        ask_high = bid_high + spread
        ask_low = bid_low + spread
        ask_close = bid_close + spread

        mid_open = (bid_open + ask_open) * 0.5 + mid_offset
        mid_high = (bid_high + ask_high) * 0.5 + mid_offset
        mid_low = (bid_low + ask_low) * 0.5 + mid_offset
        mid_close = (bid_close + ask_close) * 0.5 + mid_offset

        vol = np.full(n, float(volume), dtype=np.float64)

        cols["bid_open"].append(bid_open)
        cols["bid_high"].append(bid_high)
        cols["bid_low"].append(bid_low)
        cols["bid_close"].append(bid_close)
        cols["ask_open"].append(ask_open)
        cols["ask_high"].append(ask_high)
        cols["ask_low"].append(ask_low)
        cols["ask_close"].append(ask_close)
        cols["mid_open"].append(mid_open)
        cols["mid_high"].append(mid_high)
        cols["mid_low"].append(mid_low)
        cols["mid_close"].append(mid_close)
        cols["volume"].append(vol)

    arrays: dict[str, pa.Array] = {
        "symbol": pa.array(all_symbols, type=pa.string()),
        "ts": pa.array(all_ts, type=ts_type),
    }
    for col in _RAW_NUMERIC_COLS:
        arrays[col] = pa.array(np.concatenate(cols[col]), type=pa.float64())
    return pa.Table.from_pydict(arrays, schema=schema)
