from __future__ import annotations

import hashlib
import json
import traceback
from pathlib import Path

import pytest

from data_layer.config import ConfigError, file_digest, load_config, redact
from data_layer.constants import BLIND_START, DATA_START, PERIODS, TRAIN_START
from tests.conftest import assert_isolated_path, guard_quant_config

FAKE_OLD_URL = "https://objectstorage.ap-sydney-1.oraclecloud.com/p/secret_token_123/n/ns/b/bkt/o/"
FAKE_NEW_URL = "https://myns.objectstorage.ap-sydney-1.oci.customer-oci.com/p/secret_token_456/n/myns/b/bkt/o/"


def _valid_yaml(par_url: str = FAKE_NEW_URL, backup_prefix: str = "quant_v2_backup/") -> str:
    return (
        "oci:\n"
        f'  par_url: "{par_url}"\n'
        f'  backup_prefix: "{backup_prefix}"\n'
        "paths:\n"
        '  raw_parquet_dir: "/tmp/qp_raw"\n'
        '  wide_parquet_dir: "/tmp/qp_wide"\n'
        '  duckdb_dir: "/tmp/qp_duckdb"\n'
        '  blind_reports_dir: "/tmp/qp_blind_reports"\n'
    )


def test_constants_values() -> None:
    assert DATA_START == "2020-01-01"
    assert TRAIN_START == "2020-07-01"
    assert BLIND_START == "2025-01-01"
    assert tuple(PERIODS) == (6, 12, 24, 48, 60, 120, 240)


def test_real_home_guard_rejects_external_paths(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="RealHomeInTests"):
        guard_quant_config("/data/config.yml", tmp_path)
    with pytest.raises(RuntimeError, match="RealHomeInTests"):
        assert_isolated_path("/data/raw_parquet", tmp_path)
    inside = tmp_path / "cfg" / "config.yml"
    guard_quant_config(str(inside), tmp_path)
    assert assert_isolated_path(inside, tmp_path) == inside.resolve()


def test_load_config_valid_and_localhost_par(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.yml"
    cfg_path.write_text(_valid_yaml(par_url="http://127.0.0.1:8080/par/"), encoding="utf-8")
    cfg = load_config(cfg_path)
    assert cfg.oci.par_url == "http://127.0.0.1:8080/par/"
    assert cfg.oci.backup_prefix == "quant_v2_backup/"
    assert cfg.paths.raw_parquet_dir == Path("/tmp/qp_raw")
    assert cfg.paths.wide_parquet_dir == Path("/tmp/qp_wide")
    assert cfg.paths.duckdb_dir == Path("/tmp/qp_duckdb")
    assert cfg.paths.blind_reports_dir == Path("/tmp/qp_blind_reports")


def test_load_config_via_env_and_missing_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QUANT_CONFIG", raising=False)
    with pytest.raises(ConfigError, match="QUANT_CONFIG"):
        load_config()
    cfg_path = tmp_path / "config.yml"
    cfg_path.write_text(_valid_yaml(), encoding="utf-8")
    monkeypatch.setenv("QUANT_CONFIG", str(cfg_path))
    assert load_config().oci.par_url == FAKE_NEW_URL


def test_load_config_rejects_unknown_and_missing_keys(tmp_path: Path) -> None:
    p = tmp_path / "config.yml"
    p.write_text(_valid_yaml() + "extra: 1\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="unknown"):
        load_config(p)

    p.write_text(_valid_yaml().replace('  backup_prefix: "quant_v2_backup/"\n', ""), encoding="utf-8")
    with pytest.raises(ConfigError, match="missing"):
        load_config(p)

    p.write_text(_valid_yaml().replace("paths:\n", "paths:\n  symbols: ['EURUSD']\n"), encoding="utf-8")
    with pytest.raises(ConfigError, match="unknown"):
        load_config(p)


@pytest.mark.parametrize(
    "text",
    [
        _valid_yaml() + "oci:\n  par_url: x\n  backup_prefix: y\n",
        _valid_yaml().replace('  par_url: "' + FAKE_NEW_URL + '"\n', '  par_url: "a"\n  par_url: "b"\n'),
        "oci:\n  par_url: \"a\"\n  backup_prefix: [{k: 1, k: 2}]\n"
        "paths:\n  raw_parquet_dir: /a\n  wide_parquet_dir: /b\n  duckdb_dir: /c\n  blind_reports_dir: /d\n",
    ],
)
def test_load_config_rejects_duplicate_keys(tmp_path: Path, text: str) -> None:
    p = tmp_path / "config.yml"
    p.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigError, match="duplicate"):
        load_config(p)


@pytest.mark.parametrize(
    "text",
    [
        "base: &b\n  par_url: \"a\"\n  backup_prefix: \"b\"\noci: *b\n"
        "paths:\n  raw_parquet_dir: /a\n  wide_parquet_dir: /b\n  duckdb_dir: /c\n  blind_reports_dir: /d\n",
        "base: &b\n  backup_prefix: \"b\"\noci:\n  <<: *b\n  par_url: \"a\"\n"
        "paths:\n  raw_parquet_dir: /a\n  wide_parquet_dir: /b\n  duckdb_dir: /c\n  blind_reports_dir: /d\n",
        "oci:\n  par_url: &p \"a\"\n  backup_prefix: \"b\"\n"
        "paths:\n  raw_parquet_dir: /a\n  wide_parquet_dir: /b\n  duckdb_dir: /c\n  blind_reports_dir: /d\n",
    ],
)
def test_load_config_rejects_anchors_aliases_merge(tmp_path: Path, text: str) -> None:
    p = tmp_path / "config.yml"
    p.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigError, match="(anchor|alias|merge)"):
        load_config(p)


@pytest.mark.parametrize("word", ["on", "off", "yes", "no", "true", "false", "null"])
def test_load_config_rejects_unquoted_reserved_words_key_and_value(tmp_path: Path, word: str) -> None:
    p = tmp_path / "config.yml"
    p.write_text(_valid_yaml().replace('"quant_v2_backup/"', word), encoding="utf-8")
    with pytest.raises(ConfigError, match="unquoted"):
        load_config(p)

    p.write_text(_valid_yaml() + f"{word}: 1\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="unquoted"):
        load_config(p)


def test_load_config_allows_quoted_reserved_word_value(tmp_path: Path) -> None:
    p = tmp_path / "config.yml"
    p.write_text(_valid_yaml(backup_prefix="yes"), encoding="utf-8")
    assert load_config(p).oci.backup_prefix == "yes"


def test_load_config_rejects_empty_and_relative_paths(tmp_path: Path) -> None:
    p = tmp_path / "config.yml"
    p.write_text(_valid_yaml(par_url="   "), encoding="utf-8")
    with pytest.raises(ConfigError, match="non-empty"):
        load_config(p)

    p.write_text(_valid_yaml().replace('"/tmp/qp_raw"', '"relative/raw"'), encoding="utf-8")
    with pytest.raises(ConfigError, match="absolute"):
        load_config(p)


def test_load_config_syntax_error_from_none_no_url_leak(tmp_path: Path) -> None:
    p = tmp_path / "config.yml"
    p.write_text(f'oci:\n  par_url: "{FAKE_NEW_URL}\n  broken: [\n', encoding="utf-8")
    with pytest.raises(ConfigError, match="invalid YAML") as exc_info:
        load_config(p)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__suppress_context__ is True
    tb = "".join(traceback.format_exception(exc_info.type, exc_info.value, exc_info.tb))
    assert "objectstorage." not in tb
    assert "secret_token_456" not in tb


def test_load_config_rejects_symlink(tmp_path: Path) -> None:
    real = tmp_path / "real.yml"
    real.write_text(_valid_yaml(), encoding="utf-8")
    link = tmp_path / "link.yml"
    link.symlink_to(real)
    with pytest.raises(ConfigError, match="symlink"):
        load_config(link)


@pytest.mark.parametrize("url", [FAKE_OLD_URL, FAKE_NEW_URL])
def test_redact_json_roundtrip(url: str) -> None:
    payload = json.dumps({"e": url, "msg": f"failed fetching ({url}) [retry]"})
    cleaned = redact(payload, url)
    parsed = json.loads(cleaned)
    assert parsed["e"] == "<REDACTED_PAR_URL>"
    assert "objectstorage." not in cleaned
    assert "secret_token" not in cleaned
    # Regex fallback when par_url argument is empty
    parsed_fallback = json.loads(redact(payload, ""))
    assert parsed_fallback["e"] == "<REDACTED_PAR_URL>"


def test_file_digest_matches_sha256(tmp_path: Path) -> None:
    f = tmp_path / "sample.bin"
    raw = b"quant-platform-stage-0"
    f.write_bytes(raw)
    assert file_digest(f) == hashlib.sha256(raw).hexdigest()
