"""Static Gate 1 (AST + text prescan) and Gate 2 (contract/schema/param) validators."""

from __future__ import annotations

import ast
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import talib
import yaml

from data_layer.config import REPO_ROOT, Config, ConfigError, _StrictConfigLoader, load_config, redact
from data_layer.constants import BLIND_START, PERIODS, TRAIN_START
from data_layer.duckdb_util import DEFAULT_MEMORY_LIMIT, DEFAULT_THREADS, _quote_ident, open_duckdb
from data_layer.features import CustomFeatureSpec
from data_layer.talib_registry import BASE_COLUMNS, EXCLUDED, YAML_RESERVED, all_column_names
from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
MD_YAML_RE = re.compile(r"\A```yaml[ \t]*\r?\n(.*?)\r?\n```[ \t]*(?:\r?\n|\Z)", re.DOTALL)
ALLOWED_IMPORTS = frozenset({"numpy", "pandas", "talib", "math"})
ALLOWED_TO_METHODS = frozenset({"to_numpy", "to_frame", "to_dict", "to_list"})
MAX_AST_NODES = 300
MAX_WARMUP_BARS = 720
SANDBOX_RLIMIT_AS_BYTES = 1024 * 1024 * 1024  # Linux measured VmPeak ~443 MB at 1024 MB cap
SANDBOX_TIMEOUT_SECONDS = 30
MAX_SAMPLE_ROWS = 5000
PERTURB_SEED = 20250101

_MD_KEYS = frozenset({"name", "timeframe", "periods", "depends_on", "outputs", "warmup_bars", "degenerate_fill"})
_META_KEYS = frozenset({"name", "timeframe", "periods", "depends_on", "outputs", "warmup_bars"})
_BASE_ALL_SET = frozenset(BASE_COLUMNS)
_BASE_NUMERIC_SET = frozenset(BASE_NUMERIC_COLUMNS)
_BASE_1H_SET = frozenset(f"{c}_1h" for c in BASE_NUMERIC_COLUMNS)
_SHIFT_FUNCS = frozenset({"shift", "diff", "pct_change"})
_CALL_ONLY_METHODS = frozenset({"rolling", "ewm", "shift", "diff", "pct_change", "fillna"})
_EWM_ALLOWED_KWARGS = frozenset({"span", "adjust", "min_periods", "ignore_na"})
_EWM_FORBIDDEN_KWARGS = frozenset({"alpha", "com", "halflife"})

_FORBIDDEN_BUILTINS = frozenset(
    {
        "getattr",
        "setattr",
        "delattr",
        "eval",
        "exec",
        "compile",
        "__import__",
        "open",
        "globals",
        "locals",
        "vars",
        "dir",
        "breakpoint",
        "input",
        "type",
        "object",
        "slice",
    }
)
_UNPREFIXED_NUMPY_IO = frozenset(
    {"save", "savez", "savez_compressed", "savetxt", "load", "loadtxt", "genfromtxt", "fromregex"}
)
_FORBIDDEN_NAMES = frozenset(
    {
        "abstract",
        "empty",
        "empty_like",
        "bfill",
        "ffill",
        "interpolate",
        "roll",
        "eval",
        "query",
        "rank",
        "sort_index",
        "sort_values",
        "flip",
        "flipud",
        "gradient",
        "convolve",
        "cumsum",
        "cumprod",
        "cummax",
        "cummin",
        "expanding",
        "resample",
        "groupby",
        "asfreq",
        "aggregate",
        "random",
        "default_rng",
        "RandomState",
        "seed",
        "time",
        "now",
        "today",
        "uuid",
        "fromfile",
        "io",
        "tofile",
        "memmap",
        "DataSource",
        "npyio",
        "ctypeslib",
        "ctypes",
        "compat",
        "sys",
        "modules",
        "testing",
        "format",
        "open_memmap",
        "write_array",
    }
)
_ALL_FORBIDDEN = _FORBIDDEN_BUILTINS | _FORBIDDEN_NAMES | _UNPREFIXED_NUMPY_IO | EXCLUDED

_TALIB_PERIOD_PARAMS = frozenset(
    {
        "atrperiod",
        "averageperiod",
        "bbperiod",
        "channelperiod",
        "cmoperiod",
        "cycleperiod",
        "emaperiod",
        "fastd_period",
        "fastk_period",
        "fastperiod",
        "firstperiod",
        "jawperiod",
        "kcperiod",
        "kijunperiod",
        "lipsperiod",
        "ma1period",
        "ma2period",
        "ma3period",
        "ma4period",
        "maxperiod",
        "minperiod",
        "rankperiod",
        "roc1period",
        "roc2period",
        "roc3period",
        "roc4period",
        "rocperiod",
        "secondperiod",
        "senkoubperiod",
        "signalperiod",
        "slowd_period",
        "slowk_period",
        "slowperiod",
        "sma1period",
        "sma2period",
        "sma3period",
        "sma4period",
        "stddevperiod",
        "stopperiod",
        "streakperiod",
        "teethperiod",
        "tenkanperiod",
        "timeperiod",
        "timeperiod1",
        "timeperiod2",
        "timeperiod3",
        "wmaperiod",
    }
)


class GateValidationError(ValueError):
    """Raised when a custom feature file or directory fails path/Gate 1/Gate 2 validation."""

    def __init__(self, message: str, *, failed_gate: str = "gate_2") -> None:
        super().__init__(message)
        self.failed_gate = failed_gate


@dataclass(frozen=True)
class GateResult:
    """Result of Gate 1 or Gate 2 static validation."""

    ok: bool
    failed_gate: str | None = None
    reason: str | None = None
    meta: dict[str, Any] | None = None
    note: str | None = None


def _is_strict_int(node: ast.AST) -> int | None:
    if isinstance(node, ast.Constant) and type(node.value) is int:
        return node.value
    return None


def _is_bad_token(name: str) -> bool:
    if name in _ALL_FORBIDDEN or name.startswith("set_") or name.startswith("read_"):
        return True
    return name.startswith("to_") and name not in ALLOWED_TO_METHODS


def _prescan_forbidden_text(source: str) -> str | None:
    low = source.lower()
    for tok in ("blind", "--dump-trades"):
        if tok in low:
            return f"forbidden token '{tok}' in source or comment"
    return None


class _Gate1Visitor(ast.NodeVisitor):
    """Single AST NodeVisitor enforcing Gate 1 import, attribute, slice, and call rules."""

    def __init__(self, call_func_ids: set[int]) -> None:
        self.error: str | None = None
        self.call_func_ids = call_func_ids

    def _fail(self, msg: str) -> None:
        if self.error is None:
            self.error = msg

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            parts = alias.name.split(".")
            if parts[0] not in ALLOWED_IMPORTS:
                self._fail(f"disallowed import '{alias.name}'")
            for part in parts[1:]:
                if part.startswith("_") or _is_bad_token(part):
                    self._fail(f"forbidden import path '{alias.name}'")
            if alias.asname and (alias.asname.startswith("__") or _is_bad_token(alias.asname)):
                self._fail(f"forbidden import alias '{alias.asname}'")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.level > 0 or not node.module:
            self._fail("relative import is not allowed")
            return
        parts = node.module.split(".")
        if parts[0] not in ALLOWED_IMPORTS:
            self._fail(f"disallowed import from '{node.module}'")
        for part in parts[1:]:
            if part.startswith("_") or _is_bad_token(part):
                self._fail(f"forbidden import module '{node.module}'")
        for alias in node.names:
            if alias.name == "*":
                self._fail("wildcard import '*' is not allowed")
            elif alias.name.startswith("_") or _is_bad_token(alias.name):
                self._fail(f"forbidden imported symbol '{alias.name}'")
            if alias.asname and (alias.asname.startswith("__") or _is_bad_token(alias.asname)):
                self._fail(f"forbidden import alias '{alias.asname}'")
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id.startswith("__") or _is_bad_token(node.id):
            self._fail(f"forbidden identifier '{node.id}'")
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr.startswith("_") or _is_bad_token(node.attr):
            self._fail(f"forbidden attribute '{node.attr}'")
        elif node.attr in _CALL_ONLY_METHODS and id(node) not in self.call_func_ids:
            self._fail(f"method '{node.attr}' must be called directly")
        self.generic_visit(node)

    def visit_Subscript(self, node: ast.Subscript) -> None:
        if isinstance(node.slice, ast.Slice) and node.slice.step is not None:
            step = node.slice.step
            val = _is_strict_int(step)
            if val is None or val <= 0:
                self._fail("slice step must be a positive integer literal")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if not isinstance(node.func, (ast.Name, ast.Attribute)):
            self._fail("dynamic call target is not allowed")
        name = (
            node.func.attr
            if isinstance(node.func, ast.Attribute)
            else (node.func.id if isinstance(node.func, ast.Name) else "")
        )
        has_varkw = any(kw.arg is None for kw in node.keywords)
        if name == "fillna" and (has_varkw or any(kw.arg == "method" for kw in node.keywords)):
            self._fail("fillna(method=...) and **kwargs are not allowed")
        if name == "rolling":
            if has_varkw:
                self._fail("rolling() **kwargs is not allowed")
            if len(node.args) >= 3 and not (isinstance(node.args[2], ast.Constant) and node.args[2].value is False):
                self._fail("rolling() positional center must be False")
            for kw in node.keywords:
                if kw.arg == "center" and not (isinstance(kw.value, ast.Constant) and kw.value.value is False):
                    self._fail("rolling(center=True) is not allowed")
        if name in _SHIFT_FUNCS:
            if has_varkw:
                self._fail(f"{name}() **kwargs is not allowed")
            if node.args:
                k = _is_strict_int(node.args[0])
                if k is None or k <= 0:
                    self._fail(f"{name}() period must be a positive integer literal")
            for kw in node.keywords:
                if kw.arg == "periods":
                    k = _is_strict_int(kw.value)
                    if k is None or k <= 0:
                        self._fail(f"{name}(periods=...) must be a positive integer literal")
        self.generic_visit(node)


def check_gate1(source: str) -> GateResult:
    """Run Gate 1 text prescan and AST allow/deny checks without executing code."""
    prescan_err = _prescan_forbidden_text(source)
    if prescan_err is not None:
        return GateResult(ok=False, failed_gate="gate_1", reason=prescan_err)
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        return GateResult(ok=False, failed_gate="gate_1", reason=f"syntax error: {exc.msg}")
    node_count = sum(1 for _ in ast.walk(tree))
    if node_count > MAX_AST_NODES:
        return GateResult(
            ok=False,
            failed_gate="gate_1",
            reason=f"AST node count {node_count} exceeds limit {MAX_AST_NODES}",
        )
    call_func_ids = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    visitor = _Gate1Visitor(call_func_ids)
    visitor.visit(tree)
    if visitor.error is not None:
        return GateResult(ok=False, failed_gate="gate_1", reason=visitor.error)
    return GateResult(ok=True)


def _strict_equal(a: object, b: object) -> bool:
    if type(a) is not type(b):
        return False
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_strict_equal(x, y) for x, y in zip(a, b, strict=True))
    if isinstance(a, dict) and isinstance(b, dict):
        if set(a.keys()) != set(b.keys()):
            return False
        return all(_strict_equal(a[k], b[k]) for k in a)
    return a == b


def _is_valid_name(name: object) -> bool:
    return isinstance(name, str) and NAME_RE.fullmatch(name) is not None and name not in YAML_RESERVED


def _parse_md_header(md_text: str) -> tuple[dict[str, Any] | None, str | None, str | None]:
    m = MD_YAML_RE.match(md_text)
    if m is None:
        return None, None, "markdown must start with a ```yaml fenced block"
    try:
        parsed = yaml.load(m.group(1), Loader=_StrictConfigLoader)
    except (ConfigError, yaml.YAMLError) as exc:
        return None, None, f"invalid markdown YAML header: {exc}"
    if not isinstance(parsed, dict):
        return None, None, "markdown YAML header root must be a mapping"
    keys = set(parsed.keys())
    if keys != _MD_KEYS:
        missing = sorted(_MD_KEYS - keys)
        extra = sorted(keys - _MD_KEYS)
        return None, None, f"markdown YAML keys mismatch (missing={missing}, extra={extra})"
    deg = parsed["degenerate_fill"]
    if not isinstance(deg, dict):
        return None, None, "degenerate_fill must be a mapping"
    note = deg.get("note")
    if not isinstance(note, str) or not note.strip():
        return None, None, "degenerate_fill.note must be a non-empty string"
    return {k: parsed[k] for k in _META_KEYS}, note, None


def _extract_py_meta(tree: ast.Module) -> tuple[dict[str, Any] | None, str | None]:
    meta_nodes: list[ast.AST] = []
    has_compute = False
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1:
            t = stmt.targets[0]
            if isinstance(t, ast.Name) and t.id == "META":
                meta_nodes.append(stmt.value)
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == "META":
            if stmt.value is not None:
                meta_nodes.append(stmt.value)
        elif isinstance(stmt, ast.FunctionDef) and stmt.name == "compute":
            has_compute = True
    if len(meta_nodes) != 1:
        return None, "source must define exactly one top-level META dict"
    if not has_compute:
        return None, "source must define top-level compute(df)"
    try:
        meta_val = ast.literal_eval(meta_nodes[0])
    except (ValueError, TypeError, SyntaxError):
        return None, "META must be a Python literal dictionary"
    if not isinstance(meta_val, dict):
        return None, "META must be a dictionary"
    if set(meta_val.keys()) != _META_KEYS:
        return None, "META must contain the exact 6 required keys"
    return meta_val, None


def _talib_sig_params(func_name: str) -> list[tuple[str, str]] | None:
    fn = getattr(talib, func_name, None)
    doc = getattr(fn, "__doc__", None) if callable(fn) else None
    if not isinstance(doc, str) or not doc:
        return None
    first = doc.splitlines()[0]
    m = re.search(r"\((.*)\)", first)
    if m is None:
        return None
    params: list[tuple[str, str]] = []
    for raw in m.group(1).split(","):
        tok = raw.strip().split("=")[0].strip()
        if not tok:
            continue
        parts = tok.split()
        if len(parts) >= 2:
            params.append((parts[0], parts[1]))
    return params


def _check_gate2_calls(
    tree: ast.Module,
    *,
    warmup_bars: int,
    allowed_periods: frozenset[int],
) -> str | None:
    talib_aliases: set[str] = set()
    talib_fn_aliases: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "talib":
                    talib_aliases.add(alias.asname or "talib")
        elif isinstance(node, ast.ImportFrom) and node.module == "talib":
            for alias in node.names:
                talib_fn_aliases[alias.asname or alias.name] = alias.name

    call_func_ids = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id in talib_aliases
            and id(node) not in call_func_ids
        ):
            return f"talib.{node.attr}: must be called directly"
        if isinstance(node, ast.Name) and node.id in talib_fn_aliases and id(node) not in call_func_ids:
            return f"talib.{talib_fn_aliases[node.id]}: must be called directly"

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue

        # 1. talib.* calls (enforce PERIODS on period args, forbid non-period kwargs)
        talib_func: str | None = None
        if (
            isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id in talib_aliases
        ):
            talib_func = node.func.attr
        elif isinstance(node.func, ast.Name) and node.func.id in talib_fn_aliases:
            talib_func = talib_fn_aliases[node.func.id]

        if talib_func is not None:
            sig = _talib_sig_params(talib_func)
            for kw in node.keywords:
                if kw.arg is None:
                    return f"talib.{talib_func}: **kwargs is not allowed"
                if kw.arg not in _TALIB_PERIOD_PARAMS:
                    return f"talib.{talib_func}: non-period kwarg '{kw.arg}' is not allowed"
                val = _is_strict_int(kw.value)
                if val is None or val not in allowed_periods:
                    return f"talib.{talib_func}: period '{kw.arg}' must be an int literal in PERIODS"
            if sig is not None:
                for idx, arg in enumerate(node.args):
                    if idx >= len(sig):
                        return f"talib.{talib_func}: too many positional arguments"
                    ptype, pname = sig[idx]
                    if ptype == "ndarray":
                        continue
                    if pname not in _TALIB_PERIOD_PARAMS:
                        return f"talib.{talib_func}: non-period argument '{pname}' is not allowed"
                    val = _is_strict_int(arg)
                    if val is None or val not in allowed_periods:
                        return f"talib.{talib_func}: positional period '{pname}' must be an int literal in PERIODS"
            continue

        call_name = (
            node.func.attr
            if isinstance(node.func, ast.Attribute)
            else (node.func.id if isinstance(node.func, ast.Name) else "")
        )

        # 2. rolling(window=...)
        if call_name == "rolling":
            if any(kw.arg is None for kw in node.keywords):
                return "rolling() **kwargs is not allowed"
            if len(node.args) >= 3 and not (isinstance(node.args[2], ast.Constant) and node.args[2].value is False):
                return "rolling() positional center must be False"
            win_node: ast.AST | None = node.args[0] if node.args else None
            for kw in node.keywords:
                if kw.arg == "window":
                    win_node = kw.value
            if win_node is None:
                return "rolling() requires window=<PERIODS>"
            val = _is_strict_int(win_node)
            if val is None or val not in allowed_periods:
                return "rolling() window must be an int literal in PERIODS"

        # 3. ewm(span=<PERIODS>, adjust=False)
        elif call_name == "ewm":
            if node.args:
                return "ewm() positional arguments are not allowed; pass span=<PERIODS>, adjust=False"
            kw_map: dict[str, ast.AST] = {}
            for kw in node.keywords:
                if kw.arg is None:
                    return "ewm() **kwargs is not allowed"
                if kw.arg in _EWM_FORBIDDEN_KWARGS:
                    return f"ewm() parameter '{kw.arg}' is not allowed; use span=<PERIODS>, adjust=False"
                if kw.arg not in _EWM_ALLOWED_KWARGS:
                    return f"ewm() parameter '{kw.arg}' is not allowed"
                kw_map[kw.arg] = kw.value
            if "span" not in kw_map:
                return "ewm() requires span=<PERIODS>"
            span_val = _is_strict_int(kw_map["span"])
            if span_val is None or span_val not in allowed_periods:
                return "ewm(span=...) must be an int literal in PERIODS"
            adj = kw_map.get("adjust")
            if not (isinstance(adj, ast.Constant) and adj.value is False):
                return "ewm() requires adjust=False"

        # 4. shift(k) where 0 < k <= warmup_bars
        elif call_name == "shift":
            if any(kw.arg is None for kw in node.keywords):
                return "shift() **kwargs is not allowed"
            k_node: ast.AST | None = node.args[0] if node.args else None
            for kw in node.keywords:
                if kw.arg == "periods":
                    k_node = kw.value
            if k_node is None:
                k_val = 1
            else:
                k_int = _is_strict_int(k_node)
                if k_int is None or k_int <= 0:
                    return "shift() period must be a positive integer literal"
                k_val = k_int
            if k_val > warmup_bars:
                return f"shift({k_val}) exceeds warmup_bars={warmup_bars}"

    return None


def check_gate2(
    md_text: str,
    py_source: str,
    *,
    feature_name: str,
    existing_talib_cols: frozenset[str],
    existing_custom_cols: frozenset[str] = frozenset(),
    allowed_periods: Iterable[int] = PERIODS,
) -> GateResult:
    """Run Gate 2 contract, naming, dependency, and parameter whitelist checks without executing code."""
    md_six, note, md_err = _parse_md_header(md_text)
    if md_err is not None or md_six is None or note is None:
        return GateResult(ok=False, failed_gate="md_schema", reason=md_err)

    try:
        tree = ast.parse(py_source)
    except SyntaxError as exc:
        return GateResult(ok=False, failed_gate="gate_2", reason=f"syntax error: {exc.msg}")

    py_meta, meta_err = _extract_py_meta(tree)
    if meta_err is not None or py_meta is None:
        return GateResult(ok=False, failed_gate="meta_mismatch", reason=meta_err)

    if not _strict_equal(md_six, py_meta):
        return GateResult(ok=False, failed_gate="meta_mismatch", reason="markdown YAML 6 keys do not match META")

    allowed_p = frozenset(allowed_periods)
    name = py_meta["name"]
    if not _is_valid_name(name) or name != feature_name:
        return GateResult(ok=False, failed_gate="gate_2", reason=f"invalid or mismatched feature name: {name!r}")

    timeframe = py_meta["timeframe"]
    if not isinstance(timeframe, str) or timeframe not in ("5m", "1h"):
        return GateResult(ok=False, failed_gate="gate_2", reason=f"invalid timeframe: {timeframe!r}")

    periods = py_meta["periods"]
    if not isinstance(periods, list) or not all(type(p) is int and p in allowed_p for p in periods):
        return GateResult(ok=False, failed_gate="gate_2", reason="periods must be a list of ints in PERIODS")

    warmup_bars = py_meta["warmup_bars"]
    if type(warmup_bars) is not int or warmup_bars < 0 or warmup_bars > MAX_WARMUP_BARS:
        return GateResult(
            ok=False,
            failed_gate="gate_2",
            reason=f"warmup_bars must be an integer in [0, {MAX_WARMUP_BARS}]",
        )

    outputs = py_meta["outputs"]
    if not isinstance(outputs, list) or not outputs:
        return GateResult(ok=False, failed_gate="gate_2", reason="outputs must be a non-empty list")
    if not all(isinstance(o, str) for o in outputs):
        return GateResult(ok=False, failed_gate="gate_2", reason="outputs must contain only strings")
    if len(set(outputs)) != len(outputs):
        return GateResult(ok=False, failed_gate="gate_2", reason="outputs must contain unique names")

    talib_1h_cols = frozenset(f"{c}_1h" for c in existing_talib_cols)
    for out in outputs:
        if not _is_valid_name(out):
            return GateResult(ok=False, failed_gate="gate_2", reason=f"invalid output name: {out!r}")
        if out.endswith("_1h"):
            return GateResult(ok=False, failed_gate="gate_2", reason=f"output '{out}' must not end with '_1h'")
        if out in _BASE_ALL_SET or out in _BASE_1H_SET:
            return GateResult(ok=False, failed_gate="gate_2", reason=f"output '{out}' collides with base column")
        if out in existing_talib_cols or out in talib_1h_cols:
            return GateResult(ok=False, failed_gate="gate_2", reason=f"output '{out}' collides with TA-Lib column")
        if out in existing_custom_cols or f"{out}_1h" in existing_custom_cols:
            return GateResult(ok=False, failed_gate="gate_2", reason=f"output '{out}' collides with custom feature")

    depends_on = py_meta["depends_on"]
    if not isinstance(depends_on, list) or not depends_on or not all(isinstance(d, str) for d in depends_on):
        return GateResult(ok=False, failed_gate="gate_2", reason="depends_on must be a non-empty list of strings")

    allowed_deps = _BASE_NUMERIC_SET | existing_talib_cols
    if timeframe == "5m":
        allowed_deps = allowed_deps | talib_1h_cols
    for dep in depends_on:
        if dep in ("ts", "symbol"):
            return GateResult(ok=False, failed_gate="gate_2", reason=f"depends_on must not include '{dep}'")
        if dep not in allowed_deps:
            return GateResult(ok=False, failed_gate="gate_2", reason=f"disallowed dependency '{dep}' for {timeframe}")

    call_err = _check_gate2_calls(tree, warmup_bars=warmup_bars, allowed_periods=allowed_p)
    if call_err is not None:
        return GateResult(ok=False, failed_gate="gate_2", reason=call_err)

    return GateResult(ok=True, meta=py_meta, note=note)


def validate_feature_paths(base_dir: Path, feature_name: str) -> tuple[Path, Path]:
    """Validate parent directory, feature name, and paired .md/.py paths without following symlinks."""
    if not _is_valid_name(feature_name):
        raise GateValidationError(f"invalid feature name: {feature_name!r}", failed_gate="gate_2")
    if base_dir.is_symlink():
        raise GateValidationError(f"directory must not be a symlink: {base_dir.name}", failed_gate="gate_2")
    base_resolved = base_dir.resolve()
    md_path = base_dir / f"{feature_name}.md"
    py_path = base_dir / f"{feature_name}.py"
    for p in (md_path, py_path):
        if p.is_symlink():
            raise GateValidationError(f"feature file must not be a symlink: {p.name}", failed_gate="gate_2")
        if not p.resolve().is_relative_to(base_resolved):
            raise GateValidationError(f"feature path escapes base directory: {p.name}", failed_gate="gate_2")
        if not p.is_file():
            raise GateValidationError(f"unpaired feature files: missing {p.name}", failed_gate="gate_2")
    return md_path, py_path


def validate_custom_features_dir(
    custom_dir: Path,
    *,
    existing_talib_cols: frozenset[str],
) -> list[CustomFeatureSpec]:
    """Re-run Gate 1 and Gate 2 only on all paired files under custom_features/."""
    if custom_dir.is_symlink():
        raise GateValidationError("custom_features directory must not be a symlink", failed_gate="gate_2")
    if not custom_dir.exists():
        return []
    if not custom_dir.is_dir():
        raise GateValidationError("custom_features path is not a directory", failed_gate="gate_2")

    stems: dict[str, set[str]] = {}
    for entry in sorted(custom_dir.iterdir(), key=lambda p: p.name):
        if entry.name in (".gitkeep", "__pycache__"):
            continue
        if entry.is_symlink():
            raise GateValidationError(
                f"custom_features entry must not be a symlink: {entry.name}", failed_gate="gate_2"
            )
        if not entry.is_file():
            raise GateValidationError(f"unexpected entry in custom_features: {entry.name}", failed_gate="gate_2")
        if entry.suffix not in (".md", ".py"):
            raise GateValidationError(f"unexpected file type in custom_features: {entry.name}", failed_gate="gate_2")
        stems.setdefault(entry.stem, set()).add(entry.suffix)

    specs: list[CustomFeatureSpec] = []
    seen_custom_cols: set[str] = set()
    for name in sorted(stems.keys()):
        if stems[name] != {".md", ".py"}:
            raise GateValidationError(f"unpaired custom feature files for '{name}'", failed_gate="gate_2")
        md_path, py_path = validate_feature_paths(custom_dir, name)
        md_text = md_path.read_text(encoding="utf-8")
        py_source = py_path.read_text(encoding="utf-8")

        g1 = check_gate1(py_source)
        if not g1.ok:
            raise GateValidationError(f"{name}: {g1.reason}", failed_gate=g1.failed_gate or "gate_1")
        g2 = check_gate2(
            md_text,
            py_source,
            feature_name=name,
            existing_talib_cols=existing_talib_cols,
            existing_custom_cols=frozenset(seen_custom_cols),
        )
        if not g2.ok or g2.meta is None or g2.note is None:
            raise GateValidationError(f"{name}: {g2.reason}", failed_gate=g2.failed_gate or "gate_2")

        meta = g2.meta
        outputs = tuple(str(o) for o in meta["outputs"])
        tf = str(meta["timeframe"])
        for out in outputs:
            seen_custom_cols.add(out)
            if tf == "1h":
                seen_custom_cols.add(f"{out}_1h")
        specs.append(
            CustomFeatureSpec(
                name=name,
                timeframe=tf,
                periods=tuple(int(p) for p in meta["periods"]),
                depends_on=tuple(str(d) for d in meta["depends_on"]),
                outputs=outputs,
                warmup_bars=int(meta["warmup_bars"]),
                note=g2.note,
                py_path=py_path,
                md_path=md_path,
            )
        )
    return specs


# ---------------------------------------------------------------------------
# Stage 2c: Gate 3/4 isolated POSIX sandbox and check-feature orchestration
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SampleInfo:
    """Metadata summary for one sampled symbol (never echoed on 2025+ errors)."""

    symbol: str
    rows: int
    min_ts: str
    max_ts: str


@dataclass(frozen=True)
class SandboxResult:
    """Outcome of Gate 3 and Gate 4 execution inside the restricted subprocess."""

    ok: bool
    failed_gate: str | None = None
    reason: str | None = None
    samples: tuple[SampleInfo, ...] = ()
    vm_peak_kb: int | None = None
    vm_hwm_kb: int | None = None
    ru_maxrss_kb: int | None = None


@dataclass(frozen=True)
class CheckFeatureResult:
    """Strict 4-key JSON contract returned by check-feature CLI."""

    status: str
    feature: str
    failed_gate: str | None
    reason: str | None

    def to_dict(self) -> dict[str, str | None]:
        return {
            "status": self.status,
            "feature": self.feature,
            "failed_gate": self.failed_gate,
            "reason": self.reason,
        }


_SANDBOX_SCRIPT = r"""
import json
import pathlib
import resource
import sys


def _read_proc_mem_kb():
    vm_peak = None
    vm_hwm = None
    try:
        with open("/proc/self/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmPeak:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        vm_peak = int(parts[1])
                elif line.startswith("VmHWM:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        vm_hwm = int(parts[1])
    except OSError:
        return None, None
    return vm_peak, vm_hwm


def _write_result(result_path, payload):
    vm_peak, vm_hwm = _read_proc_mem_kb()
    payload["vm_peak_kb"] = vm_peak
    payload["vm_hwm_kb"] = vm_hwm
    payload["ru_maxrss_kb"] = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    pathlib.Path(result_path).write_text(
        json.dumps(payload, allow_nan=False, ensure_ascii=False),
        encoding="utf-8",
    )


def _fail(result_path, gate, reason):
    _write_result(result_path, {"ok": False, "failed_gate": gate, "reason": str(reason)})
    raise SystemExit(0)


def main():
    req_path = sys.argv[1]
    target_bytes = int(sys.argv[2])
    _soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    effective = target_bytes if hard == resource.RLIM_INFINITY else min(target_bytes, hard)
    resource.setrlimit(resource.RLIMIT_AS, (effective, hard))

    req = json.loads(pathlib.Path(req_path).read_text(encoding="utf-8"))
    result_path = req["result_path"]

    try:
        import numpy as np
        import pandas as pd
        import talib as _talib  # noqa: F401
    except MemoryError:
        _fail(result_path, "gate_3", "sandbox memory limit exceeded during import")

    py_path = req["py_path"]
    depends_on = req["depends_on"]
    outputs = req["outputs"]
    warmup_bars = int(req["warmup_bars"])
    perturb_seed = int(req["perturb_seed"])

    source = pathlib.Path(py_path).read_text(encoding="utf-8")
    ns = {}
    _EXEC_ERRS = (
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
    try:
        exec(compile(source, py_path, "exec"), ns)
    except MemoryError:
        _fail(result_path, "gate_3", "sandbox memory limit exceeded loading feature")
    except _EXEC_ERRS as exc:
        _fail(result_path, "gate_3", f"feature load failed: {type(exc).__name__}: {exc}")

    compute_fn = ns.get("compute")
    if not callable(compute_fn):
        _fail(result_path, "gate_3", "compute(df) is missing or not callable")

    def _make_df(data_map, n_rows):
        idx = pd.RangeIndex(n_rows)
        return pd.DataFrame(
            {col: np.ascontiguousarray(data_map[col], dtype=np.float64).copy() for col in depends_on},
            index=idx,
        )

    def _run_and_validate(data_map, n_rows, sym, check_post_nan, check_nunique):
        df_in = _make_df(data_map, n_rows)
        try:
            out = compute_fn(df_in)
        except MemoryError:
            _fail(result_path, "gate_3", f"{sym}: sandbox memory limit exceeded in compute(df)")
        except _EXEC_ERRS as exc:
            _fail(result_path, "gate_3", f"{sym}: compute(df) raised {type(exc).__name__}: {exc}")
        if not isinstance(out, pd.DataFrame):
            _fail(result_path, "gate_3", f"{sym}: compute(df) must return a DataFrame")
        if list(out.columns) != outputs:
            _fail(result_path, "gate_3", f"{sym}: output columns {list(out.columns)} != {outputs}")
        expected_idx = pd.RangeIndex(n_rows)
        if len(out) != n_rows or not out.index.equals(expected_idx):
            _fail(result_path, "gate_3", f"{sym}: output index misaligned")
        arrays = {}
        for col in outputs:
            series = out[col]
            if pd.api.types.is_bool_dtype(series.dtype):
                _fail(result_path, "gate_3", f"{sym}: column '{col}' returned bool dtype")
            if series.dtype != np.float64:
                _fail(result_path, "gate_3", f"{sym}: column '{col}' dtype {series.dtype} != float64")
            arr = np.ascontiguousarray(series.to_numpy(dtype=np.float64), dtype=np.float64)
            if np.isinf(arr).any():
                _fail(result_path, "gate_3", f"{sym}: column '{col}' produced inf")
            if check_post_nan and np.isnan(arr[warmup_bars:]).any():
                _fail(result_path, "gate_3", f"{sym}: column '{col}' has NaN after warmup_bars={warmup_bars}")
            if check_nunique:
                post = arr[warmup_bars:]
                valid = post[~np.isnan(post)]
                nuniq = int(np.unique(valid).size)
                if nuniq <= 8:
                    _fail(result_path, "gate_3", f"{sym}: column '{col}' nunique={nuniq} <= 8 after warmup")
            arrays[col] = arr
        return arrays

    def _compare(base_map, other_map, cut, sym, mode):
        require_overlap = cut > warmup_bars
        for col in outputs:
            b = base_map[col][:cut]
            o = other_map[col][:cut]
            nan_b = np.isnan(b)
            nan_o = np.isnan(o)
            if not np.array_equal(nan_b, nan_o):
                _fail(result_path, "gate_4", f"{sym}: {mode} cut={cut} col='{col}' NaN mask mismatch")
            fin = (~nan_b) & (~nan_o)
            n_fin = int(np.count_nonzero(fin))
            if require_overlap and n_fin == 0:
                _fail(result_path, "gate_4", f"{sym}: {mode} cut={cut} col='{col}' finite_overlap == 0")
            if n_fin > 0:
                max_delta = float(np.max(np.abs(b[fin] - o[fin])))
                if max_delta != 0.0:
                    _fail(
                        result_path,
                        "gate_4",
                        f"{sym}: {mode} cut={cut} col='{col}' max|delta|={max_delta} != 0.0",
                    )

    for sample in req["samples"]:
        sym = sample["symbol"]
        base_data = {
            col: np.ascontiguousarray(np.load(path, allow_pickle=False), dtype=np.float64)
            for col, path in sample["npy_paths"].items()
        }
        n_rows = int(base_data[depends_on[0]].shape[0])

        # Gate 3 baseline validation
        base_out = _run_and_validate(base_data, n_rows, sym, check_post_nan=True, check_nunique=True)

        # Gate 4 deterministic causality tests
        cuts = sorted({max(1, warmup_bars // 2), int(n_rows * 0.3), int(n_rows * 0.6), int(n_rows * 0.9)})
        cuts = [c for c in cuts if 0 < c < n_rows]
        for cut in cuts:
            # (a) Small perturbation: default_rng(20250101), *(1 + uniform(-1e-9, 1e-9))
            rng = np.random.default_rng(perturb_seed)
            pert_a = {}
            for col in depends_on:
                arr = base_data[col].copy()
                arr[cut:] = arr[cut:] * (1.0 + rng.uniform(-1e-9, 1e-9, size=n_rows - cut))
                pert_a[col] = arr
            out_a = _run_and_validate(pert_a, n_rows, sym, check_post_nan=False, check_nunique=False)
            _compare(base_out, out_a, cut, sym, "small_perturb")

            # (b) Large perturbation: *10.0 after cut
            pert_b = {}
            for col in depends_on:
                arr = base_data[col].copy()
                arr[cut:] = arr[cut:] * 10.0
                pert_b[col] = arr
            out_b = _run_and_validate(pert_b, n_rows, sym, check_post_nan=False, check_nunique=False)
            _compare(base_out, out_b, cut, sym, "large_perturb")

            # (c) Truncation check when cut > warmup_bars
            if cut > warmup_bars:
                trunc_data = {col: base_data[col][:cut].copy() for col in depends_on}
                out_c = _run_and_validate(trunc_data, cut, sym, check_post_nan=False, check_nunique=False)
                _compare(base_out, out_c, cut, sym, "truncation")

    _write_result(result_path, {"ok": True, "failed_gate": None, "reason": None})


if __name__ == "__main__":
    main()
"""


def _collect_existing_custom_cols(custom_dir: Path) -> frozenset[str]:
    """Read output column names from existing custom_features/ pairs without executing code."""
    if custom_dir.is_symlink():
        raise GateValidationError("custom_features directory must not be a symlink", failed_gate="gate_2")
    if not custom_dir.exists():
        return frozenset()
    if not custom_dir.is_dir():
        raise GateValidationError("custom_features path is not a directory", failed_gate="gate_2")
    cols: set[str] = set()
    for entry in sorted(custom_dir.iterdir(), key=lambda p: p.name):
        if entry.name in (".gitkeep", "__pycache__"):
            continue
        if entry.is_symlink():
            raise GateValidationError(
                f"custom_features entry must not be a symlink: {entry.name}",
                failed_gate="gate_2",
            )
        if not entry.is_file() or entry.suffix != ".py":
            continue
        py_src = entry.read_text(encoding="utf-8")
        try:
            tree = ast.parse(py_src)
        except SyntaxError:
            continue
        meta, err = _extract_py_meta(tree)
        if err is not None or meta is None:
            continue
        tf = meta.get("timeframe")
        outputs = meta.get("outputs")
        if not isinstance(outputs, list):
            continue
        for out in outputs:
            if isinstance(out, str):
                cols.add(out)
                if tf == "1h":
                    cols.add(f"{out}_1h")
    return frozenset(cols)


def _sample_train_view(
    duckdb_dir: Path,
    *,
    timeframe: str,
    depends_on: tuple[str, ...],
    warmup_bars: int,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
) -> tuple[list[tuple[SampleInfo, dict[str, np.ndarray]]] | None, str | None, str | None]:
    """Sample up to 2 symbols (alpha-first + most valid train bars) from train.duckdb and close DB."""
    if duckdb_dir.is_symlink():
        return None, "internal_error", "duckdb_dir must not be a symlink"
    train_db = duckdb_dir / "train.duckdb"
    if train_db.is_symlink():
        return None, "internal_error", "train.duckdb must not be a symlink"
    if not train_db.is_file():
        return None, "internal_error", "train.duckdb does not exist"

    view_name = "features_5m" if timeframe == "5m" else "features_1h"
    q_view = _quote_ident(view_name)
    not_null_cond = " AND ".join(f"{_quote_ident(dep)} IS NOT NULL" for dep in depends_on)
    proj_deps = ", ".join(_quote_ident(dep) for dep in depends_on)

    try:
        with open_duckdb(train_db, read_only=True, memory_limit=memory_limit, threads=threads) as con:
            count_sql = (
                f"SELECT symbol, COUNT(*) AS valid_cnt "
                f"FROM {q_view} "
                f"WHERE ts >= ? AND ts < ? AND {not_null_cond} "
                f"GROUP BY symbol "
                f"ORDER BY symbol ASC"
            )
            sym_rows = con.execute(count_sql, [TRAIN_START, BLIND_START]).fetchall()
            if not sym_rows:
                return None, "insufficient_sample", "no valid train rows for declared depends_on"

            first_sym = str(sym_rows[0][0])
            most_sym = str(sorted(sym_rows, key=lambda r: (-int(r[1]), str(r[0])))[0][0])
            chosen = [first_sym] if most_sym == first_sym else [first_sym, most_sym]

            sample_sql = (
                f"SELECT ts, {proj_deps} "
                f"FROM {q_view} "
                f"WHERE symbol = ? AND ts >= ? AND ts < ? AND {not_null_cond} "
                f"ORDER BY ts ASC "
                f"LIMIT {MAX_SAMPLE_ROWS}"
            )
            collected: list[tuple[SampleInfo, dict[str, np.ndarray]]] = []
            for sym in chosen:
                rows = con.execute(sample_sql, [sym, TRAIN_START, BLIND_START]).fetchall()
                n = len(rows)
                if n == 0 or int(n * 0.3) <= warmup_bars:
                    return (
                        None,
                        "insufficient_sample",
                        f"{sym}: n={n}, int(n*0.3)={int(n * 0.3)} <= warmup_bars={warmup_bars}",
                    )
                min_ts = str(rows[0][0])
                max_ts = str(rows[-1][0])
                arr_map: dict[str, np.ndarray] = {}
                for idx, dep in enumerate(depends_on, start=1):
                    arr_map[dep] = np.ascontiguousarray([float(r[idx]) for r in rows], dtype=np.float64)
                collected.append((SampleInfo(symbol=sym, rows=n, min_ts=min_ts, max_ts=max_ts), arr_map))
    except duckdb.Error as exc:
        return None, "internal_error", f"DuckDB sampling error: {exc}"

    return collected, None, None


def run_gate3_gate4_sandbox(
    *,
    py_path: Path,
    duckdb_dir: Path,
    timeframe: str,
    depends_on: tuple[str, ...],
    outputs: tuple[str, ...],
    warmup_bars: int,
    rlimit_as_bytes: int = SANDBOX_RLIMIT_AS_BYTES,
    timeout_seconds: int = SANDBOX_TIMEOUT_SECONDS,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    threads: int = DEFAULT_THREADS,
) -> SandboxResult:
    """Sample from train.duckdb, close connection, then run Gate 3 + Gate 4 in a POSIX sandbox."""
    if timeframe not in ("5m", "1h"):
        return SandboxResult(ok=False, failed_gate="gate_2", reason=f"invalid timeframe: {timeframe!r}")
    if not depends_on or not outputs:
        return SandboxResult(ok=False, failed_gate="gate_2", reason="depends_on and outputs must be non-empty")

    samples, err_gate, err_reason = _sample_train_view(
        duckdb_dir,
        timeframe=timeframe,
        depends_on=depends_on,
        warmup_bars=warmup_bars,
        memory_limit=memory_limit,
        threads=threads,
    )
    if samples is None:
        return SandboxResult(ok=False, failed_gate=err_gate, reason=err_reason)

    infos = tuple(info for info, _ in samples)
    with tempfile.TemporaryDirectory(prefix="gate3_sandbox_") as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        manifest_samples: list[dict[str, object]] = []
        for idx, (info, arr_map) in enumerate(samples):
            npy_paths: dict[str, str] = {}
            for col_idx, dep in enumerate(depends_on):
                npy_path = tmp_dir / f"sample_{idx}_{col_idx}.npy"
                np.save(npy_path, arr_map[dep], allow_pickle=False)
                npy_paths[dep] = str(npy_path)
            manifest_samples.append({"symbol": info.symbol, "npy_paths": npy_paths})

        result_path = tmp_dir / "result.json"
        req_path = tmp_dir / "request.json"
        req_path.write_text(
            json.dumps(
                {
                    "py_path": str(py_path.resolve()),
                    "depends_on": list(depends_on),
                    "outputs": list(outputs),
                    "warmup_bars": warmup_bars,
                    "perturb_seed": PERTURB_SEED,
                    "samples": manifest_samples,
                    "result_path": str(result_path),
                },
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        # Clean child env: minimal allowlist + single-threaded BLAS + MALLOC_ARENA_MAX=2
        _env_allowlist = (
            "PATH",
            "HOME",
            "TMPDIR",
            "LANG",
            "LC_ALL",
            "PYTHONPATH",
            "VIRTUAL_ENV",
            "CONDA_PREFIX",
            "LD_LIBRARY_PATH",
        )
        child_env = {k: os.environ[k] for k in _env_allowlist if k in os.environ}
        child_env["OPENBLAS_NUM_THREADS"] = "1"
        child_env["OMP_NUM_THREADS"] = "1"
        child_env["MKL_NUM_THREADS"] = "1"
        child_env["MALLOC_ARENA_MAX"] = "2"

        try:
            proc = subprocess.run(
                [sys.executable, "-c", _SANDBOX_SCRIPT, str(req_path), str(rlimit_as_bytes)],
                env=child_env,
                capture_output=True,
                text=True,
                timeout=timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return SandboxResult(
                ok=False,
                failed_gate="gate_3",
                reason=f"sandbox timed out after {timeout_seconds}s",
                samples=infos,
            )
        except OSError as exc:
            return SandboxResult(
                ok=False,
                failed_gate="internal_error",
                reason=f"failed to launch sandbox subprocess: {exc}",
                samples=infos,
            )

        if proc.returncode != 0:
            err_tail = proc.stderr.strip().splitlines()[-1] if proc.stderr.strip() else ""
            detail = f" ({err_tail})" if err_tail else ""
            return SandboxResult(
                ok=False,
                failed_gate="gate_3",
                reason=f"sandbox exited with code {proc.returncode}{detail}",
                samples=infos,
            )
        if not result_path.is_file():
            return SandboxResult(
                ok=False,
                failed_gate="internal_error",
                reason="sandbox did not produce result file",
                samples=infos,
            )
        try:
            payload = json.loads(result_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return SandboxResult(
                ok=False,
                failed_gate="internal_error",
                reason="failed to parse sandbox result JSON",
                samples=infos,
            )

        vm_peak = payload.get("vm_peak_kb")
        vm_hwm = payload.get("vm_hwm_kb")
        ru_maxrss = payload.get("ru_maxrss_kb")
        return SandboxResult(
            ok=bool(payload.get("ok")),
            failed_gate=payload.get("failed_gate"),
            reason=payload.get("reason"),
            samples=infos,
            vm_peak_kb=int(vm_peak) if isinstance(vm_peak, int) else None,
            vm_hwm_kb=int(vm_hwm) if isinstance(vm_hwm, int) else None,
            ru_maxrss_kb=int(ru_maxrss) if isinstance(ru_maxrss, int) else None,
        )


def check_feature(
    feature_name: str,
    *,
    cfg: Config | None = None,
    config_path: Path | str | None = None,
    workspace_root: Path | None = None,
    rlimit_as_bytes: int = SANDBOX_RLIMIT_AS_BYTES,
    timeout_seconds: int = SANDBOX_TIMEOUT_SECONDS,
) -> tuple[CheckFeatureResult, int]:
    """Run all 4 gates on strategy_search/_drafts/<feature_name>.{md,py} and promote on PASS.

    Returns (CheckFeatureResult, exit_code) where exit_code is:
    0 = pass, 1 = gate failure, 2 = usage / insufficient_sample / IO / symlink / bad name / duplicate error.
    """
    par_url = ""
    actual_ws = (REPO_ROOT / "strategy_search") if workspace_root is None else Path(workspace_root)

    def _fail(gate: str, reason: str, exit_code: int) -> tuple[CheckFeatureResult, int]:
        clean = redact(reason, par_url)
        return (
            CheckFeatureResult(status="fail", feature=feature_name, failed_gate=gate, reason=clean),
            exit_code,
        )

    if not _is_valid_name(feature_name):
        return _fail("gate_2", f"invalid feature name: {feature_name!r}", 2)

    if actual_ws.is_symlink():
        return _fail("gate_2", "workspace directory must not be a symlink", 2)
    drafts_dir = actual_ws / "_drafts"
    custom_dir = actual_ws / "custom_features"
    if drafts_dir.is_symlink():
        return _fail("gate_2", "_drafts directory must not be a symlink", 2)
    if custom_dir.is_symlink():
        return _fail("gate_2", "custom_features directory must not be a symlink", 2)

    try:
        draft_md, draft_py = validate_feature_paths(drafts_dir, feature_name)
    except GateValidationError as exc:
        return _fail(exc.failed_gate, str(exc), 2)

    custom_resolved = custom_dir.resolve()
    dst_md = custom_dir / f"{feature_name}.md"
    dst_py = custom_dir / f"{feature_name}.py"
    for dst in (dst_md, dst_py):
        if dst.is_symlink():
            return _fail("gate_2", f"destination must not be a symlink: {dst.name}", 2)
        if not dst.resolve().is_relative_to(custom_resolved):
            return _fail("gate_2", f"destination path escapes custom_features: {dst.name}", 2)
        if dst.exists():
            return _fail("gate_2", f"feature already exists in custom_features: {feature_name}", 2)

    try:
        existing_custom_cols = _collect_existing_custom_cols(custom_dir)
    except GateValidationError as exc:
        return _fail(exc.failed_gate, str(exc), 2)
    except OSError as exc:
        return _fail("internal_error", f"IO error inspecting custom_features: {exc}", 2)

    try:
        md_text = draft_md.read_text(encoding="utf-8")
        py_source = draft_py.read_text(encoding="utf-8")
    except OSError as exc:
        return _fail("internal_error", f"failed to read draft files: {exc}", 2)

    # Gate 1 (static AST + text prescan)
    g1 = check_gate1(py_source)
    if not g1.ok:
        return _fail(g1.failed_gate or "gate_1", g1.reason or "Gate 1 failed", 1)

    # Gate 2 (contract, schema, naming, deps, params, custom column collision)
    talib_cols = frozenset(all_column_names())
    g2 = check_gate2(
        md_text,
        py_source,
        feature_name=feature_name,
        existing_talib_cols=talib_cols,
        existing_custom_cols=existing_custom_cols,
    )
    if not g2.ok or g2.meta is None:
        return _fail(g2.failed_gate or "gate_2", g2.reason or "Gate 2 failed", 1)

    # Load config only after static Gate 1/2 pass
    try:
        active_cfg = load_config(config_path) if cfg is None else cfg
        par_url = active_cfg.oci.par_url
    except ConfigError as exc:
        return _fail("internal_error", str(exc), 2)

    meta = g2.meta
    timeframe = str(meta["timeframe"])
    depends_on = tuple(str(d) for d in meta["depends_on"])
    outputs = tuple(str(o) for o in meta["outputs"])
    warmup_bars = int(meta["warmup_bars"])

    # Gate 3 + Gate 4 (dual-symbol sampling + POSIX subprocess sandbox)
    sb = run_gate3_gate4_sandbox(
        py_path=draft_py,
        duckdb_dir=active_cfg.paths.duckdb_dir,
        timeframe=timeframe,
        depends_on=depends_on,
        outputs=outputs,
        warmup_bars=warmup_bars,
        rlimit_as_bytes=rlimit_as_bytes,
        timeout_seconds=timeout_seconds,
    )
    if not sb.ok:
        fg = sb.failed_gate or "gate_3"
        ec = 2 if fg in ("insufficient_sample", "internal_error") else 1
        return _fail(fg, sb.reason or f"{fg} failed", ec)

    # Promote paired .md + .py only after all 4 gates pass and targets remain absent/non-symlink
    if custom_dir.is_symlink():
        return _fail("gate_2", "custom_features directory must not be a symlink", 2)
    try:
        custom_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        return _fail("internal_error", f"failed to create custom_features directory: {exc}", 2)

    for dst in (dst_md, dst_py):
        if dst.is_symlink():
            return _fail("gate_2", f"destination must not be a symlink: {dst.name}", 2)
        if not dst.resolve().is_relative_to(custom_dir.resolve()):
            return _fail("gate_2", f"destination path escapes custom_features: {dst.name}", 2)
        if dst.exists():
            return _fail("gate_2", f"feature already exists in custom_features: {feature_name}", 2)

    moved_md = False
    try:
        shutil.move(str(draft_md), str(dst_md))
        moved_md = True
        shutil.move(str(draft_py), str(dst_py))
    except OSError as exc:
        if moved_md and dst_md.exists() and not draft_md.exists():
            try:
                shutil.move(str(dst_md), str(draft_md))
            except OSError:
                pass
        return _fail("internal_error", f"failed to move feature files into custom_features: {exc}", 2)

    return (
        CheckFeatureResult(status="pass", feature=feature_name, failed_gate=None, reason=None),
        0,
    )
