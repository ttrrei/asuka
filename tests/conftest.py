from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest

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
