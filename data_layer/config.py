"""Strict config.yml loader, PAR URL redaction, and streaming file digest for Layer 1."""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT: Path = Path(__file__).resolve().parent.parent

_MERGE_TAG = "tag:yaml.org,2002:merge"
_BOOL_TAG = "tag:yaml.org,2002:bool"
_NULL_TAG = "tag:yaml.org,2002:null"
_RESERVED_YAML_WORDS = frozenset({"on", "off", "yes", "no", "true", "false", "null"})
_OBJECTSTORAGE_URL_RE = re.compile(r"https?://[^\s\"'<>)\]]*objectstorage\.[^\s\"'<>)\]]+")

_TOP_KEYS = frozenset({"oci", "paths"})
_OCI_KEYS = frozenset({"par_url", "backup_prefix"})
_PATHS_KEYS = frozenset({"raw_parquet_dir", "wide_parquet_dir", "duckdb_dir", "blind_reports_dir"})


class ConfigError(ValueError):
    """Raised when config.yml cannot be safely loaded or violates the schema."""


@dataclass(frozen=True)
class OciConfig:
    par_url: str
    backup_prefix: str


@dataclass(frozen=True)
class PathsConfig:
    raw_parquet_dir: Path
    wide_parquet_dir: Path
    duckdb_dir: Path
    blind_reports_dir: Path


@dataclass(frozen=True)
class Config:
    oci: OciConfig
    paths: PathsConfig


class _StrictConfigLoader(yaml.SafeLoader):  # type: ignore[misc]  # PyYAML has no stubs
    """SafeLoader rejecting duplicate keys, anchors, aliases, merge keys, and unquoted reserved words."""

    def compose_node(self, parent: yaml.Node | None, index: object) -> yaml.Node | None:
        if self.check_event(yaml.AliasEvent):
            raise ConfigError("YAML alias is not allowed") from None
        event = self.peek_event()
        if getattr(event, "anchor", None) is not None:
            raise ConfigError("YAML anchor is not allowed") from None
        return super().compose_node(parent, index)

    def construct_scalar(self, node: yaml.ScalarNode) -> object:
        if node.style is None and (
            node.tag in (_BOOL_TAG, _NULL_TAG) or node.value.lower() in _RESERVED_YAML_WORDS
        ):
            raise ConfigError("unquoted YAML reserved word is not allowed") from None
        return super().construct_scalar(node)

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        mapping: dict[Any, Any] = {}
        for key_node, value_node in node.value:
            if key_node.tag == _MERGE_TAG:
                raise ConfigError("YAML merge key '<<' is not allowed") from None
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ConfigError("YAML mapping keys must be strings") from None
            if key in mapping:
                raise ConfigError("duplicate YAML key is not allowed") from None
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def redact(text: str, par_url: str) -> str:
    """Replace literal par_url and any objectstorage URL with <REDACTED_PAR_URL>."""
    if par_url:
        text = text.replace(par_url, "<REDACTED_PAR_URL>")
    return _OBJECTSTORAGE_URL_RE.sub("<REDACTED_PAR_URL>", text)


def file_digest(path: Path) -> str:
    """Return lowercase SHA-256 hex digest of a file using streaming reads."""
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _require_exact_keys(mapping: dict[Any, Any], expected: frozenset[str], section: str) -> None:
    keys = set(mapping.keys())
    unknown = sorted(k for k in keys if k not in expected)
    if unknown:
        raise ConfigError(f"unknown key(s) in {section}: {unknown}")
    missing = sorted(k for k in expected if k not in keys)
    if missing:
        raise ConfigError(f"missing key(s) in {section}: {missing}")


def _require_non_empty_str(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{field} must be a non-empty string")
    return value


def _require_abs_path(value: object, field: str) -> Path:
    raw = _require_non_empty_str(value, field)
    p = Path(raw)
    if not p.is_absolute():
        raise ConfigError(f"{field} must be an absolute path")
    return p


def load_config(path: Path | str | None = None) -> Config:
    """Load and strictly validate config.yml from explicit path or QUANT_CONFIG env var."""
    if path is None:
        env_path = os.environ.get("QUANT_CONFIG")
        if not env_path or not env_path.strip():
            raise ConfigError("QUANT_CONFIG environment variable is not set")
        cfg_path = Path(env_path)
    else:
        cfg_path = Path(path)

    if not cfg_path.is_absolute():
        raise ConfigError("config path must be absolute")
    if cfg_path.is_symlink():
        raise ConfigError("config path must not be a symlink")
    if not cfg_path.is_file():
        raise ConfigError("config file does not exist")

    try:
        raw_text = cfg_path.read_text(encoding="utf-8")
    except OSError:
        raise ConfigError("failed to read config file") from None

    try:
        data = yaml.load(raw_text, Loader=_StrictConfigLoader)
    except ConfigError:
        raise
    except yaml.YAMLError:
        raise ConfigError("invalid YAML in config") from None

    if not isinstance(data, dict):
        raise ConfigError("config root must be a YAML mapping")
    _require_exact_keys(data, _TOP_KEYS, "config root")

    oci_raw = data["oci"]
    paths_raw = data["paths"]
    if not isinstance(oci_raw, dict):
        raise ConfigError("oci section must be a YAML mapping")
    if not isinstance(paths_raw, dict):
        raise ConfigError("paths section must be a YAML mapping")

    _require_exact_keys(oci_raw, _OCI_KEYS, "oci")
    _require_exact_keys(paths_raw, _PATHS_KEYS, "paths")

    oci = OciConfig(
        par_url=_require_non_empty_str(oci_raw["par_url"], "oci.par_url"),
        backup_prefix=_require_non_empty_str(oci_raw["backup_prefix"], "oci.backup_prefix"),
    )
    paths = PathsConfig(
        raw_parquet_dir=_require_abs_path(paths_raw["raw_parquet_dir"], "paths.raw_parquet_dir"),
        wide_parquet_dir=_require_abs_path(paths_raw["wide_parquet_dir"], "paths.wide_parquet_dir"),
        duckdb_dir=_require_abs_path(paths_raw["duckdb_dir"], "paths.duckdb_dir"),
        blind_reports_dir=_require_abs_path(paths_raw["blind_reports_dir"], "paths.blind_reports_dir"),
    )
    return Config(oci=oci, paths=paths)
