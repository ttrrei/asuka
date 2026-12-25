"""Static Gate 1 (AST + text prescan) and Gate 2 (contract/schema/param) validators."""

from __future__ import annotations

import ast
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import talib
import yaml

from data_layer.config import ConfigError, _StrictConfigLoader
from data_layer.constants import PERIODS
from data_layer.features import CustomFeatureSpec
from data_layer.talib_registry import BASE_COLUMNS, EXCLUDED, YAML_RESERVED
from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
MD_YAML_RE = re.compile(r"\A```yaml[ \t]*\r?\n(.*?)\r?\n```[ \t]*(?:\r?\n|\Z)", re.DOTALL)
ALLOWED_IMPORTS = frozenset({"numpy", "pandas", "talib", "math"})
ALLOWED_TO_METHODS = frozenset({"to_numpy", "to_frame", "to_dict", "to_list"})
MAX_AST_NODES = 300
MAX_WARMUP_BARS = 720

_MD_KEYS = frozenset({"name", "timeframe", "periods", "depends_on", "outputs", "warmup_bars", "degenerate_fill"})
_META_KEYS = frozenset({"name", "timeframe", "periods", "depends_on", "outputs", "warmup_bars"})
_BASE_ALL_SET = frozenset(BASE_COLUMNS)
_BASE_NUMERIC_SET = frozenset(BASE_NUMERIC_COLUMNS)
_BASE_1H_SET = frozenset(f"{c}_1h" for c in BASE_NUMERIC_COLUMNS)
_SHIFT_FUNCS = frozenset({"shift", "diff", "pct_change"})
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

    def __init__(self) -> None:
        self.error: str | None = None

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
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if _is_bad_token(node.id):
            self._fail(f"forbidden identifier '{node.id}'")
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr.startswith("_") or _is_bad_token(node.attr):
            self._fail(f"forbidden attribute '{node.attr}'")
        self.generic_visit(node)

    def visit_Subscript(self, node: ast.Subscript) -> None:
        if isinstance(node.slice, ast.Slice) and node.slice.step is not None:
            step = node.slice.step
            val = _is_strict_int(step)
            if val is None or val <= 0:
                self._fail("slice step must be a positive integer literal")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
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
    visitor = _Gate1Visitor()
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
