"""Full Layer 1 build orchestration (9-step locked pipeline)."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

import duckdb
import pyarrow as pa
import talib
import yaml

from data_layer.config import REPO_ROOT, Config, ConfigError, file_digest, load_config, redact
from data_layer.constants import BLIND_START, PERIODS, TRAIN_START
from data_layer.duckdb_util import DEFAULT_MEMORY_LIMIT, DEFAULT_THREADS, _quote_literal, open_duckdb
from data_layer.features import CustomFeatureSpec, FeatureError, build_features
from data_layer.gates import GateValidationError, validate_custom_features_dir
from data_layer.talib_registry import all_column_names, catalog_talib_map
from data_layer.validate_raw import (
    BASE_NUMERIC_COLUMNS,
    RawValidationError,
    SymbolFingerprint,
    validate_raw,
)

_GIT_HEX40_RE = re.compile(r"[0-9a-f]{40}")
_BUILD_ID_RE = re.compile(r"[0-9a-f]{12}")


class BuildError(RuntimeError):
    """Raised on Layer 1 build pipeline failures with explicit stage and exit code."""

    def __init__(self, message: str, *, stage: str | None = None, exit_code: int = 1) -> None:
        super().__init__(message)
        self.stage = stage
        self.exit_code = exit_code


@dataclass(frozen=True)
class BuildResult:
    """Strict 6-key JSON contract returned by build CLI."""

    status: str
    build_id: str | None
    catalog_path: str | None
    stage: str | None
    warnings: list[dict[str, object]]
    reason: str | None

    def to_dict(self) -> dict[str, object]:
        return {
            "status": self.status,
            "build_id": self.build_id,
            "catalog_path": self.catalog_path,
            "stage": self.stage,
            "warnings": self.warnings,
            "reason": self.reason,
        }


def _talib_version_string() -> str:
    """Defensively decode talib.__ta_version__ (bytes/bytearray/str) and extract first token."""
    raw = getattr(talib, "__ta_version__", None)
    if isinstance(raw, (bytes, bytearray)):
        text = raw.decode("utf-8", errors="replace")
    elif isinstance(raw, str):
        text = raw
    else:
        text = ""
    stripped = text.strip()
    c_ver = stripped.split()[0] if stripped else "unknown"
    return f"{talib.__version__} (C {c_ver})"


def _resolve_git_tree(repo_root: Path) -> str:
    """Verify data_layer/ is clean and return HEAD:data_layer 40-char tree hash."""
    try:
        st = subprocess.run(
            ["git", "status", "--porcelain", "data_layer"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise BuildError(f"failed to invoke git status: {exc}", stage=None, exit_code=2) from None
    if st.returncode != 0:
        raise BuildError("git status failed on data_layer", stage=None, exit_code=2)
    if st.stdout.strip():
        raise BuildError("data_layer/ has uncommitted changes", stage=None, exit_code=2)
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD:data_layer"],
            cwd=repo_root,
            text=True,
            stderr=subprocess.PIPE,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        raise BuildError("git rev-parse HEAD:data_layer failed (missing commit?)", stage=None, exit_code=2) from None
    if _GIT_HEX40_RE.fullmatch(out) is None:
        raise BuildError("invalid git tree hash for HEAD:data_layer", stage=None, exit_code=2)
    return out


def _compute_raw_fingerprint(fingerprints: Sequence[SymbolFingerprint]) -> str:
    payload = [
        [fp.symbol, fp.rows, fp.min_ts.isoformat(), fp.max_ts.isoformat()]
        for fp in sorted(fingerprints, key=lambda x: x.symbol)
    ]
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _compute_custom_hash(custom_features: Sequence[CustomFeatureSpec]) -> str:
    h = hashlib.sha256()
    for cf in sorted(custom_features, key=lambda c: c.name):
        for p in (cf.md_path, cf.py_path):
            h.update(f"{p.name}:{file_digest(p)}\n".encode())
    return h.hexdigest()


def _compute_build_id(
    raw_fp_sha256: str,
    git_tree: str,
    talib_version: str,
    req_lock_sha256: str,
    custom_sha256: str,
) -> str:
    combined = "\n".join([raw_fp_sha256, git_tree, talib_version, req_lock_sha256, custom_sha256])
    return hashlib.sha256(combined.encode("utf-8")).hexdigest()[:12]


def _read_parquet_symbols(parquet_path: Path, *, memory_limit: str, threads: int) -> set[str]:
    q_path = _quote_literal(str(parquet_path.resolve()))
    with open_duckdb(memory_limit=memory_limit, threads=threads) as con:
        rows = con.execute(f"SELECT DISTINCT symbol FROM read_parquet({q_path})").fetchall()
    return {str(r[0]) for r in rows}


def _create_views(
    db_path: Path,
    *,
    f5_path: Path,
    f1_path: Path,
    build_id_path: Path,
    where_clause: str,
    memory_limit: str,
    threads: int,
) -> None:
    q_f5 = _quote_literal(str(f5_path.resolve()))
    q_f1 = _quote_literal(str(f1_path.resolve()))
    q_bid = _quote_literal(str(build_id_path.resolve()))
    with open_duckdb(db_path, memory_limit=memory_limit, threads=threads) as con:
        con.execute(
            f"CREATE OR REPLACE VIEW features_5m AS SELECT * FROM read_parquet({q_f5}) WHERE {where_clause}"
        )
        con.execute(
            f"CREATE OR REPLACE VIEW features_1h AS SELECT * FROM read_parquet({q_f1}) WHERE {where_clause}"
        )
        con.execute(
            f"CREATE OR REPLACE VIEW build_meta AS "
            f"SELECT trim(t.content) AS build_id FROM read_text({q_bid}) AS t "
            f"WHERE (SELECT count(*) FROM glob({q_bid})) > 0 AND trim(t.content) <> ''"
        )


def _write_catalog(
    catalog_path: Path,
    *,
    build_id: str,
    git_tree: str,
    talib_version: str,
    raw_fp_sha256: str,
    req_lock_sha256: str,
    symbols: Sequence[str],
    custom_features: Sequence[CustomFeatureSpec],
) -> None:
    custom_map: dict[str, dict[str, object]] = {}
    for cf in sorted(custom_features, key=lambda c: c.name):
        for out in cf.outputs:
            final_col = f"{out}_1h" if cf.timeframe == "1h" else out
            custom_map[final_col] = {
                "tf": cf.timeframe,
                "warmup_bars": cf.warmup_bars,
                "desc": cf.note,
            }
    doc: dict[str, object] = {
        "build_id": build_id,
        "git_tree": git_tree,
        "talib_version": talib_version,
        "raw_fingerprint_sha256": raw_fp_sha256,
        "requirements_lock_sha256": req_lock_sha256,
        "symbols": list(symbols),
        "timeframes": ["5m", "1h"],
        "periods": list(PERIODS),
        "base_columns": list(BASE_NUMERIC_COLUMNS),
        "talib": catalog_talib_map(),
        "custom": custom_map,
    }
    text = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)
    catalog_path.write_text(text, encoding="utf-8")


def _safe_unlink(path: Path) -> None:
    if path.is_symlink():
        raise BuildError(f"refusing to unlink symlink: {path.name}", stage=None, exit_code=2)
    path.unlink(missing_ok=True)


def run_build(
    cfg: Config | None = None,
    *,
    config_path: Path | str | None = None,
    repo_root: Path | None = None,
    workspace_root: Path | None = None,
    git_hash: str | None = None,
    requirements_lock_path: Path | None = None,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
    progress_stream: TextIO | None = None,
) -> tuple[BuildResult, int]:
    """Execute the 9-step Layer 1 build pipeline; returns (BuildResult, exit_code)."""
    actual_repo = REPO_ROOT if repo_root is None else Path(repo_root)
    actual_ws = (actual_repo / "strategy_search") if workspace_root is None else Path(workspace_root)
    actual_lock = (
        (actual_repo / "requirements.lock") if requirements_lock_path is None else Path(requirements_lock_path)
    )
    stream = sys.stderr if progress_stream is None else progress_stream
    par_url = ""
    warnings: list[dict[str, object]] = []
    current_stage: str | None = None
    lock_fd: int | None = None
    build_id_path: Path | None = None
    f5_tmp_path: Path | None = None
    f1_tmp_path: Path | None = None
    commit_started = False

    def _err(stage: str | None, msg: str, exit_code: int) -> tuple[BuildResult, int]:
        for tmp_p in (f5_tmp_path, f1_tmp_path):
            if tmp_p is not None and not tmp_p.is_symlink():
                tmp_p.unlink(missing_ok=True)
        if commit_started and build_id_path is not None and not build_id_path.is_symlink():
            build_id_path.unlink(missing_ok=True)
        clean = redact(msg, par_url)
        stream.write(f"[build] error stage={stage}: {clean}\n")
        stream.flush()
        return (
            BuildResult(
                status="error",
                build_id=None,
                catalog_path=None,
                stage=stage,
                warnings=warnings,
                reason=clean,
            ),
            exit_code,
        )

    try:
        active_cfg = load_config(config_path) if cfg is None else cfg
        par_url = active_cfg.oci.par_url

        raw_dir = active_cfg.paths.raw_parquet_dir
        wide_dir = active_cfg.paths.wide_parquet_dir
        duckdb_dir = active_cfg.paths.duckdb_dir
        for d in (raw_dir, wide_dir, duckdb_dir, actual_ws):
            if d.is_symlink():
                raise BuildError(f"configured directory must not be a symlink: {d.name}", stage=None, exit_code=2)
        if not raw_dir.is_dir():
            raise BuildError("raw_parquet_dir does not exist", stage="raw_validate", exit_code=2)
        wide_dir.mkdir(parents=True, exist_ok=True)
        duckdb_dir.mkdir(parents=True, exist_ok=True)
        actual_ws.mkdir(parents=True, exist_ok=True)

        # Step 1: non-blocking kernel flock on wide_parquet_dir/build.lock
        lock_path = wide_dir / "build.lock"
        if lock_path.is_symlink():
            raise BuildError("build.lock must not be a symlink", stage=None, exit_code=2)
        try:
            lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o644)
        except OSError as exc:
            raise BuildError(f"failed to open build.lock: {exc}", stage=None, exit_code=2) from None
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise BuildError("another build holds build.lock", stage=None, exit_code=2) from None

        # Step 2: git status clean + git rev-parse HEAD:data_layer (cwd=repo_root)
        if git_hash is None:
            git_tree = _resolve_git_tree(actual_repo)
        else:
            if not isinstance(git_hash, str) or _GIT_HEX40_RE.fullmatch(git_hash) is None:
                raise BuildError("injected git_hash must be 40-char lowercase hex", stage=None, exit_code=2)
            git_tree = git_hash

        # Step 3: full raw_validate upfront + custom_features Gate 1/2 only
        if actual_lock.is_symlink() or not actual_lock.is_file():
            raise BuildError("requirements.lock is missing or a symlink", stage=None, exit_code=2)
        req_lock_sha256 = file_digest(actual_lock)

        current_stage = "raw_validate"
        raw_files = sorted(raw_dir.glob("*.parquet"), key=lambda p: p.name)
        for rf in raw_files:
            if rf.is_symlink():
                raise RawValidationError(f"{rf.name}: raw Parquet path must not be a symlink")
        val = validate_raw(
            raw_files,
            memory_limit=memory_limit,
            threads=threads,
            temp_directory=wide_dir / "duckdb_tmp",
        )
        if not raw_files or not val.symbols:
            raise RawValidationError("no raw Parquet rows found (empty raw_parquet_dir)")
        warnings = list(val.warnings)

        custom_dir = actual_ws / "custom_features"
        talib_cols = frozenset(all_column_names())
        custom_features = validate_custom_features_dir(custom_dir, existing_talib_cols=talib_cols)

        # Step 4: symlink precheck before writing .tmp (never delete history before validation passes)
        current_stage = "features"
        train_db = duckdb_dir / "train.duckdb"
        train_wal = duckdb_dir / "train.duckdb.wal"
        blind_db = duckdb_dir / "blind.duckdb"
        catalog_path = actual_ws / "catalog.yaml"
        build_id_path = wide_dir / "BUILD_ID"
        f5_final = wide_dir / "features_5m.parquet"
        f1_final = wide_dir / "features_1h.parquet"
        f5_tmp_path = wide_dir / "features_5m.parquet.tmp"
        f1_tmp_path = wide_dir / "features_1h.parquet.tmp"
        for p in (
            blind_db,
            build_id_path,
            train_db,
            train_wal,
            catalog_path,
            f5_final,
            f1_final,
            f5_tmp_path,
            f1_tmp_path,
        ):
            if p.is_symlink():
                raise BuildError(f"target path must not be a symlink: {p.name}", stage=None, exit_code=2)

        # Step 5: stream features + in-memory ASOF to .tmp; assert cross-layer symbol equality
        feat_res = build_features(
            raw_files,
            val.symbols,
            wide_parquet_dir=wide_dir,
            custom_features=custom_features,
            memory_limit=memory_limit,
            threads=threads,
            temp_directory=wide_dir / "duckdb_tmp",
            progress_stream=stream,
            write_tmp=True,
        )
        for forbidden_tmp in ("wide_5m.parquet", "wide_1h.parquet"):
            if (wide_dir / forbidden_tmp).exists():
                raise BuildError(f"forbidden intermediate file left behind: {forbidden_tmp}", stage="merge")

        current_stage = "merge"
        syms_raw = set(val.symbols)
        syms_5m = _read_parquet_symbols(feat_res.features_5m_path, memory_limit=memory_limit, threads=threads)
        syms_1h = _read_parquet_symbols(feat_res.features_1h_path, memory_limit=memory_limit, threads=threads)
        if not (syms_raw == syms_5m == syms_1h):
            raise BuildError(
                f"symbol coverage mismatch: raw={sorted(syms_raw)} 5m={sorted(syms_5m)} 1h={sorted(syms_1h)}",
                stage="merge",
                exit_code=1,
            )

        # Step 6: 5-element build_id
        raw_fp_sha256 = _compute_raw_fingerprint(val.fingerprints)
        talib_version = _talib_version_string()
        custom_sha256 = _compute_custom_hash(custom_features)
        build_id = _compute_build_id(raw_fp_sha256, git_tree, talib_version, req_lock_sha256, custom_sha256)
        if _BUILD_ID_RE.fullmatch(build_id) is None:
            raise BuildError("generated build_id is not 12 lowercase hex", stage=None, exit_code=1)

        # Step 7: commit phase — invalidate BUILD_ID first, os.replace Parquets, rebuild train.duckdb
        commit_started = True
        _safe_unlink(build_id_path)
        if feat_res.features_1h_path != f1_final:
            os.replace(feat_res.features_1h_path, f1_final)
        if feat_res.features_5m_path != f5_final:
            os.replace(feat_res.features_5m_path, f5_final)
        _safe_unlink(train_db)
        _safe_unlink(train_wal)
        _safe_unlink(catalog_path)

        current_stage = "view"
        train_where = f"ts >= {_quote_literal(TRAIN_START)} AND ts < {_quote_literal(BLIND_START)}"
        _create_views(
            train_db,
            f5_path=f5_final,
            f1_path=f1_final,
            build_id_path=build_id_path,
            where_clause=train_where,
            memory_limit=memory_limit,
            threads=threads,
        )
        if not blind_db.exists() and not blind_db.is_symlink():
            blind_where = f"ts >= {_quote_literal(BLIND_START)}"
            _create_views(
                blind_db,
                f5_path=f5_final,
                f1_path=f1_final,
                build_id_path=build_id_path,
                where_clause=blind_where,
                memory_limit=memory_limit,
                threads=threads,
            )

        # Step 8: write catalog.yaml
        _write_catalog(
            catalog_path,
            build_id=build_id,
            git_tree=git_tree,
            talib_version=talib_version,
            raw_fp_sha256=raw_fp_sha256,
            req_lock_sha256=req_lock_sha256,
            symbols=val.symbols,
            custom_features=custom_features,
        )

        # Step 9: LAST step — write BUILD_ID (12 lowercase hex, NO trailing newline)
        build_id_path.write_text(build_id, encoding="utf-8")

        return (
            BuildResult(
                status="ok",
                build_id=build_id,
                catalog_path=str(catalog_path),
                stage=None,
                warnings=warnings,
                reason=None,
            ),
            0,
        )
    except ConfigError as exc:
        return _err(None, str(exc), 2)
    except BuildError as exc:
        return _err(exc.stage, str(exc), exc.exit_code)
    except RawValidationError as exc:
        return _err("raw_validate", str(exc), 1)
    except GateValidationError as exc:
        return _err("features", f"{exc.failed_gate}: {exc}", 1)
    except FeatureError as exc:
        return _err(exc.stage, str(exc), 1)
    except (duckdb.Error, pa.ArrowException, yaml.YAMLError) as exc:
        return _err(current_stage, str(exc), 1)
    except OSError as exc:
        return _err(current_stage, f"IO error: {exc}", 2)
    except subprocess.SubprocessError as exc:
        return _err(None, f"subprocess error: {exc}", 2)
    finally:
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)
