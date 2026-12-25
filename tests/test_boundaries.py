from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent

DATE_SPLIT_RE = re.compile(r"(2020-07-01|2025-01-01)")
FORBIDDEN_REPORT_FIELDS = frozenset(
    {"equity", "margin", "leverage", "cash_pnl", "commission", "financing"}
)
FORBIDDEN_OCI_TOKENS = (
    "wide_parquet_dir",
    "raw_parquet_dir",
    "duckdb_dir",
    "blind_reports_dir",
    ".parquet",
    ".duckdb",
)
FIXED_STRATEGY_SCRIPTS = ("pack_web.py", "unpack_web.py", "run_gemini.py")
FORBIDDEN_STRATEGY_CONFIG_TOKENS = ("QUANT_CONFIG", "config.yml")
FORBIDDEN_STRATEGY_IMPORTS = frozenset({"backtest_engine", "data_layer", "duckdb", "pyarrow"})


def _iter_py_files(root: Path, subdir: str) -> list[Path]:
    target = root / subdir
    if not target.exists():
        return []
    return sorted(p for p in target.rglob("*.py") if p.is_file())


def _parse(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _check_imports(tree: ast.AST, rel: str, forbidden: frozenset[str], rule: str) -> None:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                head = alias.name.split(".")[0]
                if head in forbidden:
                    raise AssertionError(f"{rule}: forbidden import '{alias.name}' in {rel}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            head = mod.split(".")[0] if mod else ""
            if head in forbidden:
                raise AssertionError(f"{rule}: forbidden from-import '{mod}' in {rel}")
            for alias in node.names:
                if alias.name in forbidden:
                    raise AssertionError(f"{rule}: forbidden imported name '{alias.name}' in {rel}")


def check_boundaries(repo_root: Path) -> None:
    """Run the 6+1 static boundary assertions against repo_root."""
    # Rule 3: Cross-layer imports
    for path in _iter_py_files(repo_root, "backtest_engine"):
        rel = path.relative_to(repo_root).as_posix()
        _check_imports(_parse(path), rel, frozenset({"data_layer"}), "rule_3")
    for path in _iter_py_files(repo_root, "strategy_search"):
        rel = path.relative_to(repo_root).as_posix()
        _check_imports(_parse(path), rel, FORBIDDEN_STRATEGY_IMPORTS, "rule_3")

    # Rule 1: Parquet reading forbidden outside data_layer/
    for subdir in ("backtest_engine", "strategy_search"):
        for path in _iter_py_files(repo_root, subdir):
            rel = path.relative_to(repo_root).as_posix()
            tree = _parse(path)
            _check_imports(tree, rel, frozenset({"pyarrow", "pq"}), "rule_1")
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and any(a.name == "read_parquet" for a in node.names):
                    raise AssertionError(f"rule_1: forbidden import read_parquet in {rel}")
                if isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Name) and node.func.id == "read_parquet":
                        raise AssertionError(f"rule_1: forbidden call read_parquet in {rel}")
                    if isinstance(node.func, ast.Attribute) and node.func.attr == "read_parquet":
                        raise AssertionError(f"rule_1: forbidden call .read_parquet in {rel}")
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    if "read_parquet" in node.value:
                        raise AssertionError(f"rule_1: forbidden string 'read_parquet' in {rel}")

    # Rule 2: DuckDB isolation (backtest_engine read_only=True only in duckdb_util.py; strategy_search forbidden)
    for path in _iter_py_files(repo_root, "backtest_engine"):
        rel = path.relative_to(repo_root).as_posix()
        tree = _parse(path)
        duckdb_aliases: set[str] = set()
        connect_aliases: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "duckdb" or alias.name.startswith("duckdb."):
                        duckdb_aliases.add(alias.asname or alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "duckdb":
                for alias in node.names:
                    if alias.name == "connect":
                        connect_aliases.add(alias.asname or alias.name)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            is_connect = (
                (isinstance(node.func, ast.Attribute) and node.func.attr == "connect"
                 and isinstance(node.func.value, ast.Name) and node.func.value.id in duckdb_aliases)
                or (isinstance(node.func, ast.Name) and node.func.id in connect_aliases)
            )
            if not is_connect:
                continue
            if rel != "backtest_engine/duckdb_util.py":
                raise AssertionError(
                    f"rule_2: duckdb.connect only allowed in backtest_engine/duckdb_util.py, got {rel}"
                )
            ro_kws = [kw for kw in node.keywords if kw.arg == "read_only"]
            if len(ro_kws) != 1 or not (isinstance(ro_kws[0].value, ast.Constant) and ro_kws[0].value.value is True):
                raise AssertionError(f"rule_2: duckdb.connect in {rel} must pass literal read_only=True")

    # Rule 4: Forbidden substrings in strategy_search/**/*.py (code + comments)
    for path in _iter_py_files(repo_root, "strategy_search"):
        rel = path.relative_to(repo_root).as_posix()
        text = path.read_text(encoding="utf-8")
        low = text.lower()
        for bad in ("blind", "--dump-trades"):
            if bad in low:
                raise AssertionError(f"rule_4: forbidden substring '{bad}' in {rel}")
        if path.name in FIXED_STRATEGY_SCRIPTS:
            for tok in FORBIDDEN_STRATEGY_CONFIG_TOKENS:
                if tok in text:
                    raise AssertionError(f"rule_4: forbidden config reference '{tok}' in {rel}")

    # Rule 5: Date split literals only in data_layer/constants.py
    for subdir in ("data_layer", "backtest_engine", "strategy_search"):
        for path in _iter_py_files(repo_root, subdir):
            rel = path.relative_to(repo_root).as_posix()
            if rel == "data_layer/constants.py":
                continue
            tree = _parse(path)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    if DATE_SPLIT_RE.search(node.value):
                        raise AssertionError(f"rule_5: forbidden date split literal in {rel}")

    # Rule 6: Forbidden report fields (exact string literal match) in metrics.py / runner.py
    for rel in ("backtest_engine/metrics.py", "backtest_engine/runner.py"):
        path = repo_root / rel
        if not path.exists():
            continue
        tree = _parse(path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                if node.value in FORBIDDEN_REPORT_FIELDS:
                    raise AssertionError(f"rule_6: forbidden report field '{node.value}' in {rel}")

    # Rule 7: scripts/oci_backup.py redline
    oci_script = repo_root / "scripts" / "oci_backup.py"
    if oci_script.exists():
        text = oci_script.read_text(encoding="utf-8")
        for tok in FORBIDDEN_OCI_TOKENS:
            if tok in text:
                raise AssertionError(f"rule_7: forbidden token '{tok}' in scripts/oci_backup.py")


def _write(root: Path, rel: str, content: str) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


def test_real_repo_boundaries() -> None:
    assert _iter_py_files(REPO_ROOT, "data_layer"), "data_layer/ must not be empty"
    assert _iter_py_files(REPO_ROOT, "backtest_engine"), "backtest_engine/ must not be empty"
    check_boundaries(REPO_ROOT)


@pytest.mark.parametrize(
    ("rel", "content"),
    [
        ("backtest_engine/bad.py", "import pyarrow.parquet as pq\n"),
        ("backtest_engine/bad.py", "sql = 'SELECT * FROM read_parquet(x)'\n"),
        ("strategy_search/bad.py", "def f(d):\n    return d.read_parquet('x')\n"),
    ],
)
def test_rule_1_detects_parquet_violation(tmp_path: Path, rel: str, content: str) -> None:
    _write(tmp_path, rel, content)
    with pytest.raises(AssertionError, match="rule_1"):
        check_boundaries(tmp_path)


def test_rule_1_ignores_dot_parquet_literal(tmp_path: Path) -> None:
    _write(tmp_path, "backtest_engine/ok.py", "name = 'foo.parquet'\n")
    check_boundaries(tmp_path)


@pytest.mark.parametrize(
    ("rel", "content"),
    [
        ("backtest_engine/other.py", "import duckdb\nduckdb.connect('a.duckdb', read_only=True)\n"),
        ("backtest_engine/duckdb_util.py", "import duckdb\nduckdb.connect('a.duckdb')\n"),
        ("backtest_engine/duckdb_util.py", "import duckdb\nduckdb.connect('a.duckdb', read_only=False)\n"),
        ("backtest_engine/duckdb_util.py", "from duckdb import connect as c\nc('a.duckdb')\n"),
    ],
)
def test_rule_2_detects_duckdb_violation(tmp_path: Path, rel: str, content: str) -> None:
    _write(tmp_path, rel, content)
    with pytest.raises(AssertionError, match="rule_2"):
        check_boundaries(tmp_path)


def test_rule_2_allows_read_only_true_in_duckdb_util(tmp_path: Path) -> None:
    _write(tmp_path, "backtest_engine/duckdb_util.py", "import duckdb\nduckdb.connect('a.duckdb', read_only=True)\n")
    check_boundaries(tmp_path)


@pytest.mark.parametrize(
    ("rel", "content"),
    [
        ("backtest_engine/bad.py", "from data_layer.constants import TRAIN_START\n"),
        ("strategy_search/bad.py", "import backtest_engine\n"),
        ("strategy_search/bad.py", "import data_layer\n"),
        ("strategy_search/bad.py", "import duckdb\n"),
        ("strategy_search/bad.py", "import pyarrow\n"),
    ],
)
def test_rule_3_detects_cross_layer_import(tmp_path: Path, rel: str, content: str) -> None:
    _write(tmp_path, rel, content)
    with pytest.raises(AssertionError, match="rule_3"):
        check_boundaries(tmp_path)


@pytest.mark.parametrize(
    ("rel", "content"),
    [
        ("strategy_search/s.py", "# avoid blind_spot\nx = 1\n"),
        ("strategy_search/s.py", "flag = '--dump-trades'\n"),
        ("strategy_search/pack_web.py", "k = 'QUANT_CONFIG'\n"),
        ("strategy_search/unpack_web.py", "p = 'config.yml'\n"),
        ("strategy_search/run_gemini.py", "k = 'QUANT_CONFIG'\n"),
    ],
)
def test_rule_4_detects_forbidden_substring(tmp_path: Path, rel: str, content: str) -> None:
    _write(tmp_path, rel, content)
    with pytest.raises(AssertionError, match="rule_4"):
        check_boundaries(tmp_path)


@pytest.mark.parametrize(
    ("rel", "content"),
    [
        ("data_layer/other.py", "s = '2020-07-01'\n"),
        ("backtest_engine/other.py", "s = 'WHERE ts >= 2025-01-01'\n"),
        ("strategy_search/other.py", "s = '2025-01-01'\n"),
    ],
)
def test_rule_5_detects_date_literal_outside_constants(tmp_path: Path, rel: str, content: str) -> None:
    _write(tmp_path, rel, content)
    with pytest.raises(AssertionError, match="rule_5"):
        check_boundaries(tmp_path)


def test_rule_5_allows_constants_and_compact_date(tmp_path: Path) -> None:
    _write(tmp_path, "data_layer/constants.py", "TRAIN_START = '2020-07-01'\nBLIND_START = '2025-01-01'\n")
    _write(tmp_path, "data_layer/other.py", "SEED = 20250101\nTAG = '20250101'\n")
    check_boundaries(tmp_path)


@pytest.mark.parametrize(
    ("rel", "field"),
    [
        ("backtest_engine/metrics.py", "equity"),
        ("backtest_engine/metrics.py", "margin"),
        ("backtest_engine/metrics.py", "leverage"),
        ("backtest_engine/runner.py", "cash_pnl"),
        ("backtest_engine/runner.py", "commission"),
        ("backtest_engine/runner.py", "financing"),
    ],
)
def test_rule_6_detects_forbidden_report_field(tmp_path: Path, rel: str, field: str) -> None:
    _write(tmp_path, rel, f"d = {{'{field}': 1}}\n")
    with pytest.raises(AssertionError, match="rule_6"):
        check_boundaries(tmp_path)


def test_rule_6_ignores_comments_and_partial_strings(tmp_path: Path) -> None:
    _write(
        tmp_path,
        "backtest_engine/metrics.py",
        "# equity margin\nequity_note = 'no_equity_model'\n",
    )
    check_boundaries(tmp_path)


@pytest.mark.parametrize("tok", FORBIDDEN_OCI_TOKENS)
def test_rule_7_detects_oci_backup_violation(tmp_path: Path, tok: str) -> None:
    _write(tmp_path, "scripts/oci_backup.py", f"x = '{tok}'\n")
    with pytest.raises(AssertionError, match="rule_7"):
        check_boundaries(tmp_path)
