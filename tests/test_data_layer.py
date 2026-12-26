from __future__ import annotations

import hashlib
import json
import os
import struct
import subprocess
import sys
import traceback
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data_layer.config import Config, ConfigError, file_digest, load_config, redact
from data_layer.constants import BLIND_START, DATA_START, PERIODS, TRAIN_START
from tests.conftest import assert_isolated_path, guard_quant_config, make_raw_1m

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


# =============================================================================
# Stage 1: duckdb_util, validate_raw, aggregate, and make_raw_1m()
# =============================================================================


def _write_table(table: pa.Table, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


def _mutate_col(
    table: pa.Table,
    col: str,
    values: list[object] | np.ndarray,
    col_type: pa.DataType | None = None,
) -> pa.Table:
    idx = table.schema.get_field_index(col)
    field = table.schema.field(idx)
    if col_type is None:
        arr = pa.array(values, type=field.type)
        return table.set_column(idx, field, arr)
    new_field = pa.field(col, col_type, nullable=True)
    arr = pa.array(values, type=col_type)
    return table.set_column(idx, new_field, arr)


def _float_bits(val: float) -> int:
    return struct.unpack("<Q", struct.pack("<d", val))[0]


def test_open_duckdb_settings_and_context_close(tmp_path: Path) -> None:
    import duckdb

    from data_layer.duckdb_util import open_duckdb

    tmp_dir = tmp_path / "duckdb_tmp"
    assert not tmp_dir.exists()
    with open_duckdb(temp_directory=tmp_dir) as con:
        assert not hasattr(con, "closed")
        rows = con.execute(
            "SELECT name, typed_value FROM duckdb_settings() "
            "WHERE name IN ('TimeZone', 'memory_limit', 'threads', 'temp_directory')"
        ).fetchall()
        settings = dict(rows)
        assert settings["TimeZone"] == "UTC"
        assert settings["threads"] == 4
        # DuckDB 2.0.1 reports SI '24GB' (24e9 bytes) in IEC units as '22.3 GiB'
        assert settings["memory_limit"] == "22.3 GiB"
        assert Path(str(settings["temp_directory"])).resolve() == tmp_dir.resolve()
        assert tmp_dir.is_dir()
    with pytest.raises(duckdb.ConnectionException, match="closed"):
        con.execute("SELECT 1")
    with pytest.raises(ValueError, match="NUL"):
        open_duckdb(memory_limit="1GB\x00")


def test_open_duckdb_rejects_bad_threads() -> None:
    from data_layer.duckdb_util import open_duckdb

    with pytest.raises(ValueError, match="threads"):
        open_duckdb(threads=0)
    with pytest.raises(ValueError, match="threads"):
        open_duckdb(threads=True)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "value",
    [
        r"a\b",
        r"a\\b",
        r"C:\data\file's.parquet",
        "trailing\\",
        "it's ''quoted''",
    ],
)
def test_quote_literal_duckdb_no_backslash_escape_roundtrip(value: str) -> None:
    from data_layer.duckdb_util import _quote_literal, open_duckdb

    with open_duckdb() as con:
        res = con.execute(f"SELECT {_quote_literal(value)}").fetchone()
        assert res is not None and res[0] == value


def test_quote_ident_roundtrip_and_nul_rejected() -> None:
    from data_layer.duckdb_util import _quote_ident, _quote_literal, open_duckdb

    ident = 'select "col" name'
    with open_duckdb() as con:
        res = con.execute(f"SELECT 42 AS {_quote_ident(ident)}").description
        assert res is not None and res[0][0] == ident
    with pytest.raises(ValueError, match="NUL"):
        _quote_ident("a\x00b")
    with pytest.raises(ValueError, match="NUL"):
        _quote_literal("a\x00b")


def test_open_duckdb_timezone_immunity_subprocess(tmp_path: Path) -> None:
    p = _write_table(
        make_raw_1m(
            symbols=("EUR_USD",),
            timestamps=[datetime(2020, 6, 30, 23, 55, tzinfo=UTC)],
            ts_tz="UTC",
        ),
        tmp_path / "tz_utc.parquet",
    )
    env = os.environ.copy()
    env["TZ"] = "Australia/Sydney"
    code = (
        "from data_layer.duckdb_util import open_duckdb, _quote_literal\n"
        f"path = {str(p)!r}\n"
        "with open_duckdb() as con:\n"
        "    row = con.execute(f'SELECT CAST(ts AS TIMESTAMP) FROM read_parquet({_quote_literal(path)})').fetchone()\n"
        "    print(row[0].isoformat())\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True)
    assert proc.stdout.strip() == "2020-06-30T23:55:00"


def test_make_raw_1m_warmup_before_train_start(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate

    tbl = make_raw_1m(symbols=("EUR_USD",))
    train_dt = datetime.fromisoformat(TRAIN_START)
    tbl_path = _write_table(tbl, tmp_path / "warmup_check.parquet")
    bars_5m = aggregate([tbl_path], "5m")
    bars_1h = aggregate([tbl_path], "1h")
    ts_5m = bars_5m.column("ts").to_pylist()
    ts_1h = bars_1h.column("ts").to_pylist()
    assert sum(1 for t in ts_5m if t < train_dt) >= 240
    assert sum(1 for t in ts_1h if t < train_dt) >= 120


def test_validate_raw_valid_and_fingerprints_and_index_symbols(tmp_path: Path) -> None:
    from data_layer.validate_raw import validate_raw

    syms = ("NAS100_USD", "DE30_EUR", "XAU.USD", "EUR-USD")
    p = _write_table(make_raw_1m(symbols=syms, start="2020-06-29 00:00:00", n_minutes=10), tmp_path / "m.parquet")
    res = validate_raw([p])
    assert res.symbols == sorted(syms)
    assert res.total_rows == 40
    assert res.warnings == []
    assert [fp.symbol for fp in res.fingerprints] == sorted(syms)
    for fp in res.fingerprints:
        sym, rows, min_ts, max_ts = fp
        assert sym in syms
        assert rows == 10
        assert min_ts == datetime(2020, 6, 29, 0, 0)
        assert max_ts == datetime(2020, 6, 29, 0, 9)


def test_validate_raw_second_file_missing_column_fails(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    p1 = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5), tmp_path / "f1.parquet")
    t2 = make_raw_1m(start="2020-06-02 00:00:00", n_minutes=5).drop(["volume"])
    p2 = _write_table(t2, tmp_path / "f2.parquet")
    with pytest.raises(RawValidationError, match="column"):
        validate_raw([p1, p2])


def test_validate_raw_rejects_extra_column_and_bad_numeric_types(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    base = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=3)
    p_extra = _write_table(base.append_column("extra_col", pa.array([1.0, 2.0, 3.0])), tmp_path / "extra.parquet")
    with pytest.raises(RawValidationError, match="column"):
        validate_raw([p_extra])

    p_f32 = _write_table(_mutate_col(base, "bid_open", [1.1, 1.1, 1.1], pa.float32()), tmp_path / "f32.parquet")
    with pytest.raises(RawValidationError, match="float64"):
        validate_raw([p_f32])

    p_int_vol = _write_table(_mutate_col(base, "volume", [1, 2, 3], pa.int64()), tmp_path / "ivol.parquet")
    with pytest.raises(RawValidationError, match="float64"):
        validate_raw([p_int_vol])


def test_validate_raw_rejects_in_file_duplicate_and_out_of_order(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    dup_ts = [datetime(2020, 6, 1, 0, 0), datetime(2020, 6, 1, 0, 1), datetime(2020, 6, 1, 0, 1)]
    p_dup = _write_table(make_raw_1m(timestamps=dup_ts), tmp_path / "dup.parquet")
    with pytest.raises(RawValidationError, match="row_number=2") as exc_dup:
        validate_raw([p_dup])
    assert "2020-06-01" not in str(exc_dup.value)

    rev_ts = [datetime(2020, 6, 1, 0, 0), datetime(2020, 6, 1, 0, 2), datetime(2020, 6, 1, 0, 1)]
    p_rev = _write_table(make_raw_1m(timestamps=rev_ts), tmp_path / "rev.parquet")
    with pytest.raises(RawValidationError, match="row_number=2") as exc_rev:
        validate_raw([p_rev])
    assert "2020-06-01" not in str(exc_rev.value)


def test_validate_raw_non_zero_padded_filenames_ordered_by_min_ts(tmp_path: Path) -> None:
    from data_layer.validate_raw import validate_raw

    p_oct = _write_table(make_raw_1m(start="2020-10-01 00:00:00", n_minutes=5), tmp_path / "2020_10.parquet")
    p_feb = _write_table(make_raw_1m(start="2020-02-01 00:00:00", n_minutes=5), tmp_path / "2020_2.parquet")
    res = validate_raw([p_oct, p_feb])
    assert res.total_rows == 10
    assert res.fingerprints[0].min_ts == datetime(2020, 2, 1, 0, 0)
    assert res.fingerprints[0].max_ts == datetime(2020, 10, 1, 0, 4)


@pytest.mark.parametrize(
    ("s1", "n1", "s2", "n2"),
    [
        ("2020-06-01 00:00:00", 6, "2020-06-01 00:03:00", 6),  # min_ts increases, partial overlap
        ("2020-06-01 00:00:00", 6, "2020-06-01 00:05:00", 6),  # boundary duplicate
        ("2020-06-01 00:00:00", 5, "2020-06-01 00:00:00", 5),  # identical min_ts
        ("2020-06-01 00:00:00", 11, "2020-06-01 00:02:00", 4),  # contained range
    ],
)
def test_validate_raw_rejects_cross_file_overlap_and_boundary_duplicate(
    tmp_path: Path, s1: str, n1: int, s2: str, n2: int
) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    p1 = _write_table(make_raw_1m(start=s1, n_minutes=n1), tmp_path / "a.parquet")
    p2 = _write_table(make_raw_1m(start=s2, n_minutes=n2), tmp_path / "b.parquet")
    with pytest.raises(RawValidationError, match="overlap") as exc_info:
        validate_raw([p1, p2])
    assert "2020-06-01" not in str(exc_info.value)


@pytest.mark.parametrize("bad_sym", ["EUR USD", "EUR/USD", "", "A" * 65, "EUR$USD"])
def test_validate_raw_rejects_invalid_symbol(tmp_path: Path, bad_sym: str) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    p = _write_table(make_raw_1m(symbols=(bad_sym,), start="2020-06-01 00:00:00", n_minutes=2), tmp_path / "s.parquet")
    with pytest.raises(RawValidationError, match="symbol"):
        validate_raw([p])


def test_validate_raw_timestamp_tz_and_unit_matrix(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    base = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=3)

    # Non-UTC timezone rejected
    p_syd = _write_table(
        _mutate_col(
            base,
            "ts",
            [datetime(2020, 6, 1, 0, i, tzinfo=UTC) for i in range(3)],
            pa.timestamp("us", tz="Australia/Sydney"),
        ),
        tmp_path / "syd.parquet",
    )
    with pytest.raises(RawValidationError, match="UTC"):
        validate_raw([p_syd])

    # Non-timestamp types rejected
    for idx, (arr, typ) in enumerate(
        [
            (["2020-06-01 00:00:00"] * 3, pa.string()),
            ([1, 2, 3], pa.int64()),
            ([datetime(2020, 6, 1).date()] * 3, pa.date32()),
        ]
    ):
        p_bad = _write_table(_mutate_col(base, "ts", arr, typ), tmp_path / f"bad_ts_{idx}.parquet")
        with pytest.raises(RawValidationError, match="timestamp"):
            validate_raw([p_bad])

    # Dirty ns with sub-microsecond remainder rejected
    dirty_ns = pa.array(
        [1_590_969_600_000_000_000, 1_590_969_660_000_000_123, 1_590_969_720_000_000_000],
        type=pa.int64(),
    ).cast(pa.timestamp("ns"))
    p_dirty_ns = _write_table(
        base.set_column(1, pa.field("ts", pa.timestamp("ns")), dirty_ns),
        tmp_path / "dirty_ns.parquet",
    )
    with pytest.raises(RawValidationError, match="sub-microsecond"):
        validate_raw([p_dirty_ns])

    # Clean ns (divisible by 1000) accepted
    clean_ns = pa.array(
        [1_590_969_600_000_000_000, 1_590_969_660_000_000_000, 1_590_969_720_000_000_000],
        type=pa.int64(),
    ).cast(pa.timestamp("ns", tz="UTC"))
    p_clean_ns = _write_table(
        base.set_column(1, pa.field("ts", pa.timestamp("ns", tz="UTC")), clean_ns),
        tmp_path / "clean_ns.parquet",
    )
    assert validate_raw([p_clean_ns]).total_rows == 3

    # Null ts rejected
    p_null_ts = _write_table(
        _mutate_col(base, "ts", [datetime(2020, 6, 1, 0, 0), None, datetime(2020, 6, 1, 0, 2)]),
        tmp_path / "null_ts.parquet",
    )
    with pytest.raises(RawValidationError, match="null"):
        validate_raw([p_null_ts])

    # UTC tz-aware us accepted
    p_utc = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=3, ts_tz="UTC"), tmp_path / "utc.parquet")
    assert validate_raw([p_utc]).total_rows == 3


def test_validate_raw_price_ohlc_and_spread_rules(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    # True flat bar allowed
    p_flat = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=3, flat=True), tmp_path / "flat.parquet")
    assert validate_raw([p_flat]).total_rows == 3

    # bid_high < ask_low (cross-side) allowed
    t_cross = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=1, flat=True, spread=0.01)
    assert t_cross.column("bid_high")[0].as_py() < t_cross.column("ask_low")[0].as_py()
    assert validate_raw([_write_table(t_cross, tmp_path / "cross_side.parquet")]).total_rows == 1

    # ask_open < bid_open rejected
    t_ao = _mutate_col(t_cross, "ask_open", [t_cross.column("bid_open")[0].as_py() - 0.001])
    with pytest.raises(RawValidationError, match="price"):
        validate_raw([_write_table(t_ao, tmp_path / "bad_ao.parquet")])

    # ask_close < bid_close rejected
    t_ac = _mutate_col(t_cross, "ask_close", [t_cross.column("bid_close")[0].as_py() - 0.001])
    with pytest.raises(RawValidationError, match="price"):
        validate_raw([_write_table(t_ac, tmp_path / "bad_ac.parquet")])

    # mid_high < max(mid_open, mid_close) rejected
    t_mh = _mutate_col(t_cross, "mid_high", [t_cross.column("mid_open")[0].as_py() - 0.001])
    with pytest.raises(RawValidationError, match="price"):
        validate_raw([_write_table(t_mh, tmp_path / "bad_mh.parquet")])

    # mid_low > min(mid_open, mid_close) rejected
    t_ml = _mutate_col(t_cross, "mid_low", [t_cross.column("mid_open")[0].as_py() + 0.001])
    with pytest.raises(RawValidationError, match="price"):
        validate_raw([_write_table(t_ml, tmp_path / "bad_ml.parquet")])

    # mid_open <= 0, NaN, inf rejected
    for name, bad_val in [("zero", 0.0), ("nan", float("nan")), ("inf", float("inf"))]:
        t_bad = _mutate_col(t_cross, "mid_open", [bad_val])
        with pytest.raises(RawValidationError, match="price"):
            validate_raw([_write_table(t_bad, tmp_path / f"bad_mid_{name}.parquet")])


def test_validate_raw_volume_matrix_and_4_condition_warning(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    # Flat bars with volume=0 -> NO warning
    p_ok = _write_table(
        make_raw_1m(start="2020-06-01 00:00:00", n_minutes=3, flat=True, volume=0.0),
        tmp_path / "vol_ok.parquet",
    )
    assert validate_raw([p_ok]).warnings == []

    # 6 rows covering NULL, NaN, and each of the 4 move conditions with volume=0 (including open==close & high!=low)
    t = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=6, flat=True, volume=0.0)
    vols: list[float | None] = [None, float("nan"), 0.0, 0.0, 0.0, 0.0]
    t = _mutate_col(t, "volume", vols)
    # row 2: bid_high != bid_low (with open == close)
    bh = t.column("bid_high").to_pylist()
    bh[2] += 0.001
    t = _mutate_col(t, "bid_high", bh)
    # row 3: bid_close != bid_open (with bid_high and ask_close/ask_high kept valid)
    bc = t.column("bid_close").to_pylist()
    bh = t.column("bid_high").to_pylist()
    ac = t.column("ask_close").to_pylist()
    ah = t.column("ask_high").to_pylist()
    bc[3] += 0.001
    bh[3] = bc[3]
    ac[3] = bc[3] + 0.0002
    ah[3] = ac[3]
    t = _mutate_col(
        _mutate_col(_mutate_col(_mutate_col(t, "bid_close", bc), "bid_high", bh), "ask_close", ac),
        "ask_high",
        ah,
    )
    # row 4: mid_high != mid_low (bid flat, open == close)
    mh = t.column("mid_high").to_pylist()
    mh[4] += 0.001
    t = _mutate_col(t, "mid_high", mh)
    # row 5: mid_close != mid_open (bid flat)
    mc = t.column("mid_close").to_pylist()
    mh = t.column("mid_high").to_pylist()
    mc[5] += 0.001
    mh[5] = mc[5]
    t = _mutate_col(_mutate_col(t, "mid_close", mc), "mid_high", mh)

    res = validate_raw([_write_table(t, tmp_path / "vol_warn.parquet")])
    assert res.warnings == [{"symbol": "EUR_USD", "code": "volume_null_or_zero_with_move", "count": 6}]

    # Blocked volume values: -1, inf, -inf (must NOT echo offending value or timestamp)
    base = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=2)
    for name, bad_val in [("neg", -123.45), ("pinf", float("inf")), ("ninf", float("-inf"))]:
        p_bad = _write_table(_mutate_col(base, "volume", [bad_val, 1.0]), tmp_path / f"vol_{name}.parquet")
        with pytest.raises(RawValidationError, match="volume") as exc_info:
            validate_raw([p_bad])
        msg = str(exc_info.value)
        assert "-123.45" not in msg
        assert "2020-06-01" not in msg


def test_validate_raw_empty_file_schema(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    empty = make_raw_1m(n_minutes=0)
    p_empty = _write_table(empty, tmp_path / "empty.parquet")
    res = validate_raw([p_empty])
    assert res.total_rows == 0
    assert res.fingerprints == []
    assert res.warnings == []

    p_bad = _write_table(empty.drop(["mid_close"]), tmp_path / "empty_bad.parquet")
    with pytest.raises(RawValidationError, match="column"):
        validate_raw([p_bad])


def test_aggregate_direct_mid_arg_min_arg_max_and_tail_trim(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate

    # Build 2020-06-01 00:00..01:02 (63 minutes) with deliberate mid_offset != 0
    tbl = make_raw_1m(
        symbols=("EUR_USD",),
        start="2020-06-01 00:00:00",
        n_minutes=63,
        mid_offset=0.0050,
        volume=1.5,
    )
    p = _write_table(tbl, tmp_path / "raw.parquet")
    bars_5m = aggregate([p], "5m")
    bars_1h = aggregate([p], "1h")

    # 63 min: complete 5m bars are 00:00..00:55 (12 bars); 01:00 (01:00..01:02) trimmed
    assert bars_5m.num_rows == 12
    assert bars_5m.column("ts")[0].as_py() == datetime(2020, 6, 1, 0, 0)
    assert bars_5m.column("ts")[-1].as_py() == datetime(2020, 6, 1, 0, 55)

    # First 5m bar matches raw rows 0..4 directly (mid NOT recomputed as (bid+ask)/2)
    assert bars_5m.column("mid_open")[0].as_py() == tbl.column("mid_open")[0].as_py()
    assert bars_5m.column("mid_close")[0].as_py() == tbl.column("mid_close")[4].as_py()
    assert bars_5m.column("mid_high")[0].as_py() == max(tbl.column("mid_high").to_pylist()[:5])
    assert bars_5m.column("mid_low")[0].as_py() == min(tbl.column("mid_low").to_pylist()[:5])
    recomputed_mid = 0.5 * (bars_5m.column("bid_open")[0].as_py() + bars_5m.column("ask_open")[0].as_py())
    assert abs(bars_5m.column("mid_open")[0].as_py() - recomputed_mid) > 0.004
    assert bars_5m.column("volume")[0].as_py() == pytest.approx(7.5)

    # Complete 1h bar: only 00:00 (01:00 trimmed)
    assert bars_1h.num_rows == 1
    assert bars_1h.column("ts")[0].as_py() == datetime(2020, 6, 1, 0, 0)
    assert bars_1h.column("mid_open")[0].as_py() == tbl.column("mid_open")[0].as_py()
    assert bars_1h.column("mid_close")[0].as_py() == tbl.column("mid_close")[59].as_py()
    assert bars_1h.column("volume")[0].as_py() == pytest.approx(90.0)


def test_aggregate_shuffled_input_threads4_bit_equal(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate

    # 10 minutes with tricky float64 fractional volumes (order-sensitive in naive SUM)
    tbl = make_raw_1m(symbols=("EUR_USD",), start="2020-06-01 00:00:00", n_minutes=10)
    vols = [1.0, 1e-16, 1e-16, 0.1, 0.2, 2.0, 0.3, 1e-16, 3.0, 1e-16]
    tbl = _mutate_col(tbl, "volume", vols)
    p_ord = _write_table(tbl, tmp_path / "ord.parquet")

    perm = [9, 2, 7, 0, 5, 1, 8, 3, 6, 4]
    p_shuf1 = _write_table(tbl.take(perm), tmp_path / "shuf1.parquet")
    perm2 = [2, 1, 7, 9, 4, 3, 6, 5, 8, 0]
    p_shuf2 = _write_table(tbl.take(perm2), tmp_path / "shuf2.parquet")

    ref = aggregate([p_ord], "5m", threads=4)
    out1 = aggregate([p_shuf1], "5m", threads=4)
    out2 = aggregate([p_shuf2], "5m", threads=4)
    assert ref.equals(out1)
    assert ref.equals(out2)
    for col in ref.column_names[2:]:
        for a, b, c in zip(
            ref.column(col).to_pylist(),
            out1.column(col).to_pylist(),
            out2.column(col).to_pylist(),
            strict=True,
        ):
            assert _float_bits(a) == _float_bits(b) == _float_bits(c)


def test_aggregate_volume_nan_and_null_become_zero_float64(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate

    tbl = make_raw_1m(symbols=("EUR_USD",), start="2020-06-01 00:00:00", n_minutes=10)
    vols: list[float | None] = [
        float("nan"), float("nan"), None, float("nan"), None,
        float("nan"), None, 1.5, 2.25, 0.0,
    ]
    tbl = _mutate_col(tbl, "volume", vols)
    p = _write_table(tbl, tmp_path / "nan_vol.parquet")
    out = aggregate([p], "5m")
    assert out.num_rows == 2
    assert pa.types.is_float64(out.schema.field("volume").type)
    assert out.column("volume").null_count == 0
    assert out.column("volume")[0].as_py() == 0.0
    assert not np.isnan(out.column("volume")[0].as_py())
    assert out.column("volume")[1].as_py() == 3.75


def test_aggregate_empty_table_matches_nonempty_schema(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate

    p_non = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5), tmp_path / "non.parquet")
    p_short = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=2), tmp_path / "short.parquet")
    p_empty = _write_table(make_raw_1m(n_minutes=0), tmp_path / "empty.parquet")

    non_empty = aggregate([p_non], "5m")
    empty_list = aggregate([], "5m")
    empty_file = aggregate([p_empty], "5m")
    empty_filtered = aggregate([p_non], "5m", symbol="NO_SUCH")
    empty_trimmed = aggregate([p_short], "5m")

    assert non_empty.num_rows == 1
    assert non_empty.schema.field("ts").type == pa.timestamp("us")
    assert non_empty.schema.field("ts").type.tz is None
    assert non_empty.schema.field("symbol").type == pa.string()
    assert non_empty.schema.metadata is None
    for emp in (empty_list, empty_file, empty_filtered, empty_trimmed):
        assert emp.num_rows == 0
        assert emp.schema.equals(non_empty.schema, check_metadata=True)


def test_aggregate_symbol_filter_on_multi_symbol_shard(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate

    tbl = make_raw_1m(symbols=("EUR_USD", "NAS100_USD"), start="2020-06-01 00:00:00", n_minutes=10)
    p = _write_table(tbl, tmp_path / "shard.parquet")
    out = aggregate([p], "5m", symbol="NAS100_USD")
    assert out.num_rows == 2
    assert set(out.column("symbol").to_pylist()) == {"NAS100_USD"}


def test_aggregate_clears_pandas_metadata_and_normalizes_utc_ns(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate
    from data_layer.validate_raw import RawValidationError

    tbl = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5, ts_unit="ns", ts_tz="UTC")
    # Attach fake pandas metadata (simulating legacy Parquet with tz/ns metadata)
    tbl = tbl.replace_schema_metadata({b"pandas": b'{"index_columns": []}'})
    p = _write_table(tbl, tmp_path / "legacy_ns.parquet")
    out = aggregate([p], "5m")
    assert out.num_rows == 1
    assert out.schema.field("ts").type == pa.timestamp("us")
    assert out.schema.field("ts").type.tz is None
    assert out.schema.metadata is None
    df = out.to_pandas()
    assert str(df["ts"].dtype) == "datetime64[us]"

    dirty_ns = pa.array(
        [1_590_969_600_000_000_000 + i * 60_000_000_000 + (7 if i == 2 else 0) for i in range(5)],
        type=pa.int64(),
    ).cast(pa.timestamp("ns"))
    p_dirty = _write_table(
        tbl.set_column(1, pa.field("ts", pa.timestamp("ns")), dirty_ns),
        tmp_path / "dirty_ns.parquet",
    )
    with pytest.raises(RawValidationError, match="sub-microsecond"):
        aggregate([p_dirty], "5m")


def test_aggregate_tz_australia_sydney_2020_06_30_2355(tmp_path: Path) -> None:
    ts = [datetime(2020, 6, 30, 23, 55 + i, tzinfo=UTC) for i in range(5)]
    p = _write_table(make_raw_1m(timestamps=ts, ts_tz="UTC"), tmp_path / "edge.parquet")
    env = os.environ.copy()
    env["TZ"] = "Australia/Sydney"
    code = (
        "from data_layer.aggregate import aggregate; "
        f"out = aggregate([{str(p)!r}], '5m'); "
        "assert out.num_rows == 1; "
        "print(out.column('ts')[0].as_py().isoformat())"
    )
    proc = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True)
    assert proc.stdout.strip() == "2020-06-30T23:55:00"


def test_aggregate_rejects_bad_timeframe_and_missing_column(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate
    from data_layer.validate_raw import RawValidationError

    with pytest.raises(ValueError, match="timeframe"):
        aggregate([], "15m")
    p1 = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5), tmp_path / "f1.parquet")
    p2 = _write_table(make_raw_1m(start="2020-06-02 00:00:00", n_minutes=5).drop(["volume"]), tmp_path / "f2.parquet")
    with pytest.raises(RawValidationError, match="column"):
        aggregate([p1, p2], "5m")


def test_validate_raw_rejects_symlink_missing_and_bad_symbol_type_and_allows_large_string(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate
    from data_layer.validate_raw import RawValidationError, validate_raw

    real_path = _write_table(make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5), tmp_path / "real.parquet")
    sym_link = tmp_path / "link.parquet"
    sym_link.symlink_to(real_path)
    with pytest.raises(RawValidationError, match="symlink"):
        validate_raw([sym_link])
    with pytest.raises(RawValidationError, match="symlink"):
        aggregate([sym_link], "5m")

    with pytest.raises(RawValidationError, match="does not exist"):
        validate_raw([tmp_path / "missing.parquet"])

    tbl = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5)
    p_large = _write_table(_mutate_col(tbl, "symbol", ["EUR_USD"] * 5, pa.large_string()), tmp_path / "large.parquet")
    assert validate_raw([p_large]).symbols == ["EUR_USD"]
    agg_large = aggregate([p_large], "5m")
    assert agg_large.num_rows == 1
    assert agg_large.schema.field("symbol").type == pa.string()

    p_int_sym = _write_table(_mutate_col(tbl, "symbol", [1] * 5, pa.int64()), tmp_path / "int_sym.parquet")
    with pytest.raises(RawValidationError, match="string"):
        validate_raw([p_int_sym])


def test_validate_raw_bid_ask_failures_and_2025_non_leakage(tmp_path: Path) -> None:
    from data_layer.validate_raw import RawValidationError, validate_raw

    base_2025 = make_raw_1m(start="2025-06-01 00:00:00", n_minutes=2, flat=True)
    bad_cases = [
        ("null_bid", "bid_open", [None, 1.1]),
        ("neg_bid", "bid_open", [-99.99, 1.1]),
        ("ninf_ask", "ask_close", [float("-inf"), 1.1002]),
        ("bid_high_lt_open", "bid_high", [base_2025.column("bid_open")[0].as_py() - 0.001, 1.1]),
        ("ask_low_gt_open", "ask_low", [base_2025.column("ask_open")[0].as_py() + 0.001, 1.1002]),
    ]
    for name, col, vals in bad_cases:
        p = _write_table(_mutate_col(base_2025, col, vals), tmp_path / f"{name}.parquet")
        with pytest.raises(RawValidationError, match="price") as exc_info:
            validate_raw([p])
        msg = str(exc_info.value)
        assert "2025-06-01" not in msg
        assert "-99.99" not in msg


def test_validate_raw_and_aggregate_s_ms_and_clean_naive_ns(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate
    from data_layer.validate_raw import validate_raw

    for unit in ("s", "ms", "ns"):
        tbl = make_raw_1m(start="2020-06-01 00:00:00", n_minutes=5, ts_unit=unit, ts_tz=None)
        p = _write_table(tbl, tmp_path / f"unit_{unit}.parquet")
        res = validate_raw([p])
        assert res.total_rows == 5
        out = aggregate([p], "5m")
        assert out.num_rows == 1
        assert out.schema.field("ts").type == pa.timestamp("us")
        assert out.schema.field("ts").type.tz is None
        assert out.column("ts")[0].as_py() == datetime(2020, 6, 1, 0, 0)


def test_aggregate_multi_symbol_independent_trim_sparse_buckets_and_bid_ask(tmp_path: Path) -> None:
    from data_layer.aggregate import aggregate
    from data_layer.validate_raw import validate_raw

    # EUR_USD: sparse 00:00 bucket (00:01, 00:04) + weekend gap; max_ts=04:59 keeps 04:55 5m & 04:00 1h
    # USD_JPY: max_ts=04:58 trims 04:55 5m & 04:00 1h while keeping 00:00/01:00 1h & 04:50 5m
    eur_ts = [
        datetime(2020, 6, 5, 0, 1),
        datetime(2020, 6, 5, 0, 4),
        datetime(2020, 6, 7, 4, 50),
        datetime(2020, 6, 7, 4, 59),
    ]
    jpy_ts = [
        datetime(2020, 6, 5, 0, 1),
        datetime(2020, 6, 5, 1, 0),
        datetime(2020, 6, 7, 4, 50),
        datetime(2020, 6, 7, 4, 58),
    ]
    t_eur = make_raw_1m(symbols=("EUR_USD",), timestamps=eur_ts, base_price=1.1000, spread=0.0002, volume=2.0)
    t_jpy = make_raw_1m(symbols=("USD_JPY",), timestamps=jpy_ts, base_price=105.0, spread=0.02, volume=3.0)
    t_eur = _mutate_col(t_eur, "bid_open", [1.1010, 1.1090, 1.1020, 1.1030])
    t_eur = _mutate_col(t_eur, "bid_high", [1.1050, 1.1100, 1.1040, 1.1060])
    t_eur = _mutate_col(t_eur, "bid_low", [1.0990, 1.1000, 1.1010, 1.1020])
    t_eur = _mutate_col(t_eur, "bid_close", [1.1020, 1.1080, 1.1030, 1.1050])
    t_eur = _mutate_col(t_eur, "ask_open", [1.1012, 1.1092, 1.1022, 1.1032])
    t_eur = _mutate_col(t_eur, "ask_high", [1.1052, 1.1102, 1.1042, 1.1062])
    t_eur = _mutate_col(t_eur, "ask_low", [1.0992, 1.1002, 1.1012, 1.1022])
    t_eur = _mutate_col(t_eur, "ask_close", [1.1022, 1.1082, 1.1032, 1.1052])

    p_eur = _write_table(t_eur, tmp_path / "eur.parquet")
    p_jpy = _write_table(t_jpy, tmp_path / "jpy.parquet")
    assert validate_raw([p_eur, p_jpy]).total_rows == 8

    bars_5m = aggregate([p_eur, p_jpy], "5m")
    # No empty gap-fill bars emitted across weekend gap
    assert list(zip(bars_5m.column("symbol").to_pylist(), bars_5m.column("ts").to_pylist(), strict=True)) == [
        ("EUR_USD", datetime(2020, 6, 5, 0, 0)),
        ("EUR_USD", datetime(2020, 6, 7, 4, 50)),
        ("EUR_USD", datetime(2020, 6, 7, 4, 55)),
        ("USD_JPY", datetime(2020, 6, 5, 0, 0)),
        ("USD_JPY", datetime(2020, 6, 5, 1, 0)),
        ("USD_JPY", datetime(2020, 6, 7, 4, 50)),
    ]
    assert bars_5m.column("bid_open")[0].as_py() == pytest.approx(1.1010)
    assert bars_5m.column("bid_high")[0].as_py() == pytest.approx(1.1100)
    assert bars_5m.column("bid_low")[0].as_py() == pytest.approx(1.0990)
    assert bars_5m.column("bid_close")[0].as_py() == pytest.approx(1.1080)
    assert bars_5m.column("ask_open")[0].as_py() == pytest.approx(1.1012)
    assert bars_5m.column("ask_high")[0].as_py() == pytest.approx(1.1102)
    assert bars_5m.column("ask_low")[0].as_py() == pytest.approx(1.0992)
    assert bars_5m.column("ask_close")[0].as_py() == pytest.approx(1.1082)
    assert bars_5m.column("volume")[0].as_py() == pytest.approx(4.0)

    bars_1h = aggregate([p_eur, p_jpy], "1h")
    assert list(zip(bars_1h.column("symbol").to_pylist(), bars_1h.column("ts").to_pylist(), strict=True)) == [
        ("EUR_USD", datetime(2020, 6, 5, 0, 0)),
        ("EUR_USD", datetime(2020, 6, 7, 4, 0)),
        ("USD_JPY", datetime(2020, 6, 5, 0, 0)),
        ("USD_JPY", datetime(2020, 6, 5, 1, 0)),
    ]


# =============================================================================
# Stage 2a: static talib_registry.py
# =============================================================================

_STAGE2A_EXPECTED_EXCLUDED: frozenset[str] = frozenset(
    {
        # Baseline (5)
        "MAXINDEX",
        "MININDEX",
        "MINMAXINDEX",
        "MAVP",
        "ZIGZAG",
        # Running accumulators (9)
        "AD",
        "ASI",
        "CUMSUM",
        "NVI",
        "OBV",
        "PVI",
        "PVT",
        "VWAP",
        "WAD",
        # +-inf / overflow / giant values (6)
        "SORTINO",
        "RVOL",
        "SHARPE",
        "COSH",
        "EXP",
        "SINH",
        # Two-input non-single-instrument operators (6)
        "ADD",
        "SUB",
        "MULT",
        "DIV",
        "BETA",
        "CORREL",
        # Non-decaying trend / Hilbert (6)
        "HT_DCPERIOD",
        "HT_DCPHASE",
        "HT_PHASOR",
        "HT_SINE",
        "HT_TRENDLINE",
        "MAMA",
        # Slow convergence (1)
        "KVO",
    }
)
_STAGE2A_YAML_RESERVED: frozenset[str] = frozenset({"on", "off", "yes", "no", "true", "false", "null"})
_STAGE2A_BASE_COLUMNS: tuple[str, ...] = (
    "symbol",
    "ts",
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
_STAGE2A_COL_RE = r"[a-z][a-z0-9_]{0,63}"


def _make_stage2a_ohlcv(n: int, *, seed: int = 42, base: float = 1.1, amp: float = 0.004) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(seed)
    c = np.ascontiguousarray(base + np.cumsum(rng.normal(0.0, amp, n)), dtype=np.float64)
    c = np.maximum(c, 0.2)
    prev_c = np.concatenate(([c[0]], c[:-1]))
    o = np.ascontiguousarray(np.maximum(prev_c + rng.normal(0.0, amp * 0.3, n), 0.2), dtype=np.float64)
    h = np.ascontiguousarray(np.maximum(o, c) + np.abs(rng.normal(0.0, amp * 0.7, n)), dtype=np.float64)
    low = np.ascontiguousarray(
        np.maximum(np.minimum(o, c) - np.abs(rng.normal(0.0, amp * 0.7, n)), 0.05),
        dtype=np.float64,
    )
    v = np.ascontiguousarray(rng.uniform(50.0, 200.0, n), dtype=np.float64)
    return {"open": o, "high": h, "low": low, "close": c, "real": c, "volume": v}


def _make_stage2a_unit_domain(n: int, *, seed: int = 99) -> dict[str, np.ndarray]:
    """Synthetic series strictly inside [0.4, 0.9] so ACOS/ASIN stay in domain [-1, 1]."""
    raw = _make_stage2a_ohlcv(n, seed=seed, base=0.7, amp=0.005)
    out: dict[str, np.ndarray] = {}
    for k, arr in raw.items():
        if k == "volume":
            out[k] = arr
        else:
            out[k] = np.ascontiguousarray(np.clip(arr, 0.4, 0.9), dtype=np.float64)
    return out


def _make_stage2a_adversarial_scenarios() -> dict[str, dict[str, np.ndarray]]:
    walk600 = _make_stage2a_ohlcv(600, seed=101)

    i600 = np.arange(600, dtype=np.float64)
    cm = np.ascontiguousarray(1.1 + 0.001 * i600, dtype=np.float64)
    om = np.ascontiguousarray(cm - 0.0005, dtype=np.float64)
    hm = np.ascontiguousarray(cm + 0.0005, dtype=np.float64)
    lm = np.ascontiguousarray(om - 0.0005, dtype=np.float64)
    vm = np.ascontiguousarray(np.full(600, 100.0), dtype=np.float64)
    mono600 = {"open": om, "high": hm, "low": lm, "close": cm, "real": cm, "volume": vm}

    cf = np.ascontiguousarray(np.full(200, 1.1), dtype=np.float64)
    vf = np.ascontiguousarray(np.full(200, 100.0), dtype=np.float64)
    flat200 = {"open": cf, "high": cf, "low": cf, "close": cf, "real": cf, "volume": vf}

    wz = _make_stage2a_ohlcv(200, seed=202)
    vz = np.ascontiguousarray(np.concatenate((np.zeros(120), np.full(80, 100.0))), dtype=np.float64)
    zernz200 = {**wz, "volume": vz}

    zerov200 = {
        **_make_stage2a_ohlcv(200, seed=303),
        "volume": np.ascontiguousarray(np.zeros(200), dtype=np.float64),
    }

    ig = np.arange(100, dtype=np.float64)
    cg = np.ascontiguousarray(1.1 * (1.001**ig), dtype=np.float64)
    og = np.ascontiguousarray(cg * 0.9999, dtype=np.float64)
    hg = np.ascontiguousarray(cg * 1.0002, dtype=np.float64)
    lg = np.ascontiguousarray(og * 0.9998, dtype=np.float64)
    vg = np.ascontiguousarray(np.full(100, 100.0), dtype=np.float64)
    geo_up100 = {"open": og, "high": hg, "low": lg, "close": cg, "real": cg, "volume": vg}

    return {
        "walk600": walk600,
        "mono600": mono600,
        "flat200": flat200,
        "zernz200": zernz200,
        "zerov200": zerov200,
        "geo_up100": geo_up100,
    }


def _leading_nan_count(arr: np.ndarray) -> int:
    finite_idx = np.flatnonzero(~np.isnan(arr))
    return int(finite_idx[0]) if finite_idx.size else int(arr.shape[0])


def _parse_talib_doc_outputs(func_name: str) -> list[str]:
    import talib

    doc = getattr(talib, func_name).__doc__ or ""
    lines = [ln.strip() for ln in doc.splitlines() if ln.strip()]
    outs: list[str] = []
    in_out = False
    for ln in lines:
        if ln.startswith("Outputs:"):
            in_out = True
            continue
        if in_out:
            outs.append(ln)
    return outs


def test_talib_registry_static_ast_and_no_inf_mask() -> None:
    import ast

    reg_path = Path(__file__).resolve().parent.parent / "data_layer" / "talib_registry.py"
    source = reg_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert "get_functions" not in source
    assert "isinf" not in source
    assert "isfinite" not in source
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            assert not any(
                (isinstance(kw.value, ast.Name) and kw.arg == "metaclass") for kw in node.keywords
            )
            assert node.decorator_list == []
        if isinstance(node, ast.FunctionDef):
            assert node.decorator_list == []


def test_talib_registry_bidirectional_sets_and_counts() -> None:
    import talib

    from data_layer.talib_registry import (
        BASE_COLUMNS,
        EXCLUDED,
        TALIB_REGISTRY,
        all_column_names,
        iter_entries,
    )

    assert len(EXCLUDED) == 33
    assert EXCLUDED == _STAGE2A_EXPECTED_EXCLUDED
    assert set(TALIB_REGISTRY) & EXCLUDED == set()
    talib_funcs = set(talib.get_functions())
    assert talib_funcs - EXCLUDED == set(TALIB_REGISTRY)
    assert len(TALIB_REGISTRY) == 217
    assert tuple(BASE_COLUMNS) == _STAGE2A_BASE_COLUMNS

    entries = list(iter_entries())
    cols = all_column_names()
    assert len(entries) == 827
    assert len(cols) == 1027
    assert len(BASE_COLUMNS) + len(cols) == 1042
    assert len(BASE_COLUMNS) + 2 * len(cols) == 2069


def test_talib_registry_special_groups_and_naming_rules() -> None:
    import re

    from data_layer.constants import PERIODS as CONST_PERIODS
    from data_layer.talib_registry import (
        BASE_COLUMNS,
        TALIB_REGISTRY,
        all_column_names,
        iter_entries,
    )

    assert tuple(CONST_PERIODS) == (6, 12, 24, 48, 60, 120, 240)

    # MACD 12 groups
    macd_entries = TALIB_REGISTRY["MACD"]
    assert len(macd_entries) == 12
    expected_macd = {
        (f, s, sig) for f in (6, 12, 24) for s in (12, 24, 48) if f < s for sig in (6, 12)
    }
    actual_macd = set()
    for e in macd_entries:
        p = dict(e.params)
        f, s, sig = int(p["fastperiod"]), int(p["slowperiod"]), int(p["signalperiod"])
        actual_macd.add((f, s, sig))
        assert [o.column for o in e.outputs] == [
            f"macd_{f}_{s}_{sig}",
            f"macd_signal_{f}_{s}_{sig}",
            f"macd_hist_{f}_{s}_{sig}",
        ]
    assert actual_macd == expected_macd

    # STOCH 12 groups
    stoch_entries = TALIB_REGISTRY["STOCH"]
    assert len(stoch_entries) == 12
    expected_stoch = {(fk, sk, sd) for fk in (6, 12, 24) for sk in (6, 12) for sd in (6, 12)}
    actual_stoch = set()
    for e in stoch_entries:
        p = dict(e.params)
        assert p["slowk_matype"] == 0
        assert p["slowd_matype"] == 0
        fk, sk, sd = int(p["fastk_period"]), int(p["slowk_period"]), int(p["slowd_period"])
        actual_stoch.add((fk, sk, sd))
        assert [o.column for o in e.outputs] == [
            f"stoch_k_{fk}_{sk}_{sd}",
            f"stoch_d_{fk}_{sk}_{sd}",
        ]
    assert actual_stoch == expected_stoch

    # ULTOSC 2 groups
    ult_entries = TALIB_REGISTRY["ULTOSC"]
    assert len(ult_entries) == 2
    assert [dict(e.params) for e in ult_entries] == [
        {"timeperiod1": 6, "timeperiod2": 12, "timeperiod3": 24},
        {"timeperiod1": 12, "timeperiod2": 24, "timeperiod3": 48},
    ]
    assert [[o.column for o in e.outputs] for e in ult_entries] == [
        ["ultosc_6_12_24"],
        ["ultosc_12_24_48"],
    ]

    # Expanded column name hygiene
    cols = all_column_names()
    assert len(cols) == len(set(cols))
    base_set = set(BASE_COLUMNS)
    for col in cols:
        assert re.fullmatch(_STAGE2A_COL_RE, col), f"bad column name: {col!r}"
        assert "." not in col
        assert not col.endswith("_1h")
        assert col not in _STAGE2A_YAML_RESERVED
        assert col not in base_set

    # Representative normalized names (no decimal non-period default params in column names)
    col_set = set(cols)
    for expected_name in (
        "alma_6",
        "t3_240",
        "percentile_120",
        "rsi_12",
        "sarext",
        "fractal_up_2_2",
        "fractal_down_2_2",
    ):
        assert expected_name in col_set

    # All non-matype integer params must come from PERIODS (except FRACTAL default 2/2, omitted)
    for e in iter_entries():
        for k, v in e.params:
            if "matype" in k:
                assert isinstance(v, int)
            else:
                assert isinstance(v, int) and v in CONST_PERIODS, f"{e.func} param {k}={v}"


def test_talib_registry_multi_output_dispatch_and_errors() -> None:
    import talib

    from data_layer.talib_registry import TALIB_REGISTRY, compute_entry

    main_data = _make_stage2a_ohlcv(2200, seed=42)
    mono600 = _make_stage2a_adversarial_scenarios()["mono600"]
    multi_count = 0
    for func_name, entries in TALIB_REGISTRY.items():
        doc_outs = _parse_talib_doc_outputs(func_name)
        assert len(doc_outs) >= 1
        if len(doc_outs) > 1:
            multi_count += 1
        for entry in entries:
            assert entry.func == func_name, f"{func_name}: entry.func={entry.func!r} mismatch"
            assert len(entry.outputs) == len(doc_outs), f"{func_name} output arity mismatch"
            assert [o.out_index for o in entry.outputs] == list(range(len(doc_outs)))
            assert [o.output_name for o in entry.outputs] == doc_outs
            if len(doc_outs) > 1:
                args = [np.ascontiguousarray(main_data[r], dtype=np.float64) for r in entry.inputs]
                raw = getattr(talib, entry.func)(*args, **dict(entry.params))
                assert isinstance(raw, tuple) and len(raw) == len(doc_outs)
                got = compute_entry(entry, main_data)
                assert list(got.keys()) == [o.column for o in entry.outputs]
                arrays: list[np.ndarray] = []
                for spec in entry.outputs:
                    expected = np.ascontiguousarray(raw[spec.out_index], dtype=np.float64)
                    actual = got[spec.column]
                    assert np.array_equal(actual, expected, equal_nan=True), (
                        f"{func_name}/{spec.column} mismatch with raw[{spec.out_index}]"
                    )
                    arrays.append(actual)
                assert any(not np.array_equal(arrays[0], arr, equal_nan=True) for arr in arrays[1:]), (
                    f"{func_name}: multi-output columns are all identical"
                )
    assert multi_count == 32

    # Independent semantic checks guarding against swapped column names
    bb = compute_entry(TALIB_REGISTRY["BBANDS"][0], main_data)
    bb_fin = ~np.isnan(bb["bbands_upper_6"]) & ~np.isnan(bb["bbands_middle_6"]) & ~np.isnan(bb["bbands_lower_6"])
    assert bb_fin.any()
    assert np.all(bb["bbands_upper_6"][bb_fin] >= bb["bbands_middle_6"][bb_fin])
    assert np.all(bb["bbands_middle_6"][bb_fin] >= bb["bbands_lower_6"][bb_fin])
    assert np.any(bb["bbands_upper_6"][bb_fin] > bb["bbands_lower_6"][bb_fin])

    dc = compute_entry(TALIB_REGISTRY["DONCHIAN"][0], main_data)
    dc_fin = (
        ~np.isnan(dc["donchian_upper_6"])
        & ~np.isnan(dc["donchian_middle_6"])
        & ~np.isnan(dc["donchian_lower_6"])
    )
    assert dc_fin.any()
    assert np.all(dc["donchian_upper_6"][dc_fin] >= dc["donchian_middle_6"][dc_fin])
    assert np.all(dc["donchian_middle_6"][dc_fin] >= dc["donchian_lower_6"][dc_fin])
    assert np.any(dc["donchian_upper_6"][dc_fin] > dc["donchian_lower_6"][dc_fin])

    mm = compute_entry(TALIB_REGISTRY["MINMAX"][0], main_data)
    mm_fin = ~np.isnan(mm["minmax_min_6"]) & ~np.isnan(mm["minmax_max_6"])
    assert mm_fin.any()
    assert np.all(mm["minmax_max_6"][mm_fin] >= mm["minmax_min_6"][mm_fin])
    assert np.any(mm["minmax_max_6"][mm_fin] > mm["minmax_min_6"][mm_fin])

    eri = compute_entry(TALIB_REGISTRY["ERI"][0], main_data)
    eri_fin = ~np.isnan(eri["eri_bull_6"]) & ~np.isnan(eri["eri_bear_6"])
    assert eri_fin.any()
    assert np.all(eri["eri_bull_6"][eri_fin] >= eri["eri_bear_6"][eri_fin])
    assert np.any(eri["eri_bull_6"][eri_fin] > eri["eri_bear_6"][eri_fin])

    macd_entry = next(
        e
        for e in TALIB_REGISTRY["MACD"]
        if dict(e.params) == {"fastperiod": 12, "slowperiod": 24, "signalperiod": 12}
    )
    mc = compute_entry(macd_entry, main_data)
    mc_fin = (
        ~np.isnan(mc["macd_12_24_12"])
        & ~np.isnan(mc["macd_signal_12_24_12"])
        & ~np.isnan(mc["macd_hist_12_24_12"])
    )
    assert mc_fin.any()
    assert np.allclose(
        mc["macd_hist_12_24_12"][mc_fin],
        mc["macd_12_24_12"][mc_fin] - mc["macd_signal_12_24_12"][mc_fin],
        rtol=0.0,
        atol=1e-12,
    )

    ar = compute_entry(TALIB_REGISTRY["AROON"][0], mono600)
    assert ar["aroon_up_6"][-1] == 100.0
    assert ar["aroon_down_6"][-1] == 0.0

    st = compute_entry(TALIB_REGISTRY["SUPERTREND"][0], mono600)
    assert st["supertrend_trend_6"][-1] == 1.0
    assert st["supertrend_6"][-1] < mono600["close"][-1]

    vx = compute_entry(TALIB_REGISTRY["VORTEX"][0], mono600)
    assert vx["vortex_plus_6"][-1] > vx["vortex_minus_6"][-1]

    # compute_entry rejects missing input key
    with pytest.raises(KeyError, match="close"):
        compute_entry(TALIB_REGISTRY["ATR"][0], {"high": np.ones(10), "low": np.ones(10)})


def test_talib_registry_hints_and_catalog_map() -> None:
    from data_layer.talib_registry import all_column_names, catalog_talib_map

    cmap = catalog_talib_map()
    assert list(cmap.keys()) == all_column_names()
    for _col, meta in cmap.items():
        assert meta["tf"] == "5m|1h"
        assert isinstance(meta["warmup_bars"], int) and meta["warmup_bars"] >= 0
        if "hint" in meta:
            assert isinstance(meta["hint"], str) and meta["hint"].strip() != ""

    for col in cmap:
        if col.startswith(("roc_", "willr_", "max_", "min_", "mom_", "atr_", "mfi_", "stoch_", "fractal_")):
            assert "hint" in cmap[col] and cmap[col]["hint"], f"missing hint for {col}"
    for col in ("trange", "ema_240", "adx_120", "sarext", "acos", "asin"):
        assert "hint" in cmap[col] and cmap[col]["hint"], f"missing hint for {col}"

    assert "neg" in str(cmap["sarext"]["hint"]).lower() and "short" in str(cmap["sarext"]["hint"]).lower()
    for trig in ("acos", "asin"):
        h = str(cmap[trig]["hint"])
        assert "[-1, 1]" in h
    for frac in ("fractal_up_2_2", "fractal_down_2_2"):
        h = str(cmap[frac]["hint"])
        assert "0.0" in h and "100.0" in h and "+-1" in h


def test_talib_registry_warmup_bars_ge_measured_lookback() -> None:
    from data_layer.talib_registry import TALIB_REGISTRY, compute_entry, iter_entries

    main_data = _make_stage2a_ohlcv(2200, seed=42)
    unit_data = _make_stage2a_unit_domain(2200, seed=99)

    t3_240 = next(e for e in TALIB_REGISTRY["T3"] if dict(e.params)["timeperiod"] == 240)
    assert t3_240.warmup_bars >= 1434

    # Verify ACOS/ASIN out-of-domain (constant 1.10 > 1.0) indeed produces all NaN
    oob_data = {k: np.full(20, 1.10, dtype=np.float64) for k in ("open", "high", "low", "close", "real", "volume")}
    for trig in ("ACOS", "ASIN"):
        out_oob = compute_entry(TALIB_REGISTRY[trig][0], oob_data)
        for arr in out_oob.values():
            assert np.isnan(arr).all()

    for entry in iter_entries():
        data = unit_data if entry.func in ("ACOS", "ASIN") else main_data
        out = compute_entry(entry, data)
        for col, arr in out.items():
            assert arr.dtype == np.float64, f"{col} dtype={arr.dtype}"
            assert arr.flags["C_CONTIGUOUS"]
            assert not np.isinf(arr).any(), f"{col} produced +/-inf"
            assert np.isfinite(arr).any(), f"{col} had zero finite values (n_fin == 0)"
            lb = _leading_nan_count(arr)
            assert lb < 2200, f"{col} had zero non-NaN values"
            assert entry.warmup_bars >= lb, f"{entry.func}/{col}: warmup_bars={entry.warmup_bars} < lookback={lb}"


def test_talib_registry_all_entries_causal_truncation_and_future_perturbation() -> None:
    from data_layer.talib_registry import compute_entry, iter_entries

    main_data = _make_stage2a_ohlcv(2200, seed=42)
    unit_data = _make_stage2a_unit_domain(2200, seed=99)
    cut = 1700

    main_trunc = {k: np.ascontiguousarray(v[:cut], dtype=np.float64) for k, v in main_data.items()}
    main_pert = {
        k: np.ascontiguousarray(np.where(np.arange(len(v)) >= cut, v * 10.0, v), dtype=np.float64)
        for k, v in main_data.items()
    }
    unit_trunc = {k: np.ascontiguousarray(v[:cut], dtype=np.float64) for k, v in unit_data.items()}
    unit_pert = {
        k: np.ascontiguousarray(np.where(np.arange(len(v)) >= cut, v * 10.0, v), dtype=np.float64)
        for k, v in unit_data.items()
    }

    for entry in iter_entries():
        if entry.func in ("ACOS", "ASIN"):
            d_full, d_trunc, d_pert = unit_data, unit_trunc, unit_pert
        else:
            d_full, d_trunc, d_pert = main_data, main_trunc, main_pert

        out_full = compute_entry(entry, d_full)
        out_trunc = compute_entry(entry, d_trunc)
        out_pert = compute_entry(entry, d_pert)

        for o in entry.outputs:
            col = o.column
            a = out_full[col][:cut]
            b = out_trunc[col]
            c = out_pert[col][:cut]
            mask_a = np.isnan(a)
            assert np.array_equal(mask_a, np.isnan(b)), f"{col} truncation NaN mask mismatch"
            assert np.array_equal(mask_a, np.isnan(c)), f"{col} perturbation NaN mask mismatch"
            fin = ~mask_a
            n_fin = int(np.count_nonzero(fin))
            assert n_fin > 0, f"{col} causal check had n_fin == 0"
            assert float(np.max(np.abs(a[fin] - b[fin]))) == 0.0, f"{col} truncation delta != 0"
            assert float(np.max(np.abs(a[fin] - c[fin]))) == 0.0, f"{col} future x10 delta != 0"


def test_talib_registry_six_adversarial_scenarios_zero_inf_float64() -> None:
    from data_layer.talib_registry import compute_entry, iter_entries

    scenarios = _make_stage2a_adversarial_scenarios()
    scenarios["walk2200"] = _make_stage2a_ohlcv(2200, seed=404)
    cf_long = np.ascontiguousarray(np.full(1600, 1.1), dtype=np.float64)
    vf_long = np.ascontiguousarray(np.full(1600, 100.0), dtype=np.float64)
    scenarios["flat1600"] = {
        "open": cf_long,
        "high": cf_long,
        "low": cf_long,
        "close": cf_long,
        "real": cf_long,
        "volume": vf_long,
    }
    wz_long = _make_stage2a_ohlcv(1600, seed=505)
    scenarios["zerov1600"] = {**wz_long, "volume": np.ascontiguousarray(np.zeros(1600), dtype=np.float64)}
    scenarios["unit_walk2200"] = _make_stage2a_unit_domain(2200, seed=606)
    scenarios["high_price_600"] = _make_stage2a_ohlcv(600, seed=707, base=50000.0, amp=200.0)

    for sname, sdata in scenarios.items():
        for entry in iter_entries():
            out = compute_entry(entry, sdata)
            for col, arr in out.items():
                assert arr.dtype == np.float64, f"{sname}/{col} dtype={arr.dtype}"
                assert arr.flags["C_CONTIGUOUS"], f"{sname}/{col} not contiguous"
                assert not np.isinf(arr).any(), f"{sname}/{col} produced +/-inf"
                if sname == "walk2200" and entry.func not in ("ACOS", "ASIN"):
                    assert np.isfinite(arr).any(), f"{sname}/{col} had zero finite values"
                if sname == "unit_walk2200" and entry.func in ("ACOS", "ASIN"):
                    assert np.isfinite(arr).any(), f"{sname}/{col} had zero finite values"


def test_talib_registry_fractal_triggers_nonzero_100() -> None:
    from data_layer.talib_registry import TALIB_REGISTRY, compute_entry

    data = _make_stage2a_ohlcv(2200, seed=42)
    out = compute_entry(TALIB_REGISTRY["FRACTAL"][0], data)
    assert set(out.keys()) == {"fractal_up_2_2", "fractal_down_2_2"}
    for col in ("fractal_up_2_2", "fractal_down_2_2"):
        arr = out[col]
        assert arr.dtype == np.float64
        uniq = set(np.unique(arr).tolist())
        assert uniq <= {0.0, 100.0}
        assert np.count_nonzero(arr == 100.0) > 0, f"{col} never triggered 100.0"

    # Hand-crafted 5-bar golden slices (strict pivot at index 2 reported causally at index 4)
    peak_out = compute_entry(
        TALIB_REGISTRY["FRACTAL"][0],
        {
            "high": np.array([1.0, 2.0, 5.0, 2.0, 1.0], dtype=np.float64),
            "low": np.array([0.5, 0.5, 0.5, 0.5, 0.5], dtype=np.float64),
        },
    )
    assert np.array_equal(peak_out["fractal_up_2_2"], np.array([0.0, 0.0, 0.0, 0.0, 100.0]))
    assert np.array_equal(peak_out["fractal_down_2_2"], np.array([0.0, 0.0, 0.0, 0.0, 0.0]))

    trough_out = compute_entry(
        TALIB_REGISTRY["FRACTAL"][0],
        {
            "high": np.array([5.0, 5.0, 5.0, 5.0, 5.0], dtype=np.float64),
            "low": np.array([4.0, 3.0, 1.0, 3.0, 4.0], dtype=np.float64),
        },
    )
    assert np.array_equal(trough_out["fractal_up_2_2"], np.array([0.0, 0.0, 0.0, 0.0, 0.0]))
    assert np.array_equal(trough_out["fractal_down_2_2"], np.array([0.0, 0.0, 0.0, 0.0, 100.0]))


def test_compute_entry_noncontiguous_int64_and_dispatch_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    import talib

    from data_layer.talib_registry import TALIB_REGISTRY, OutputSpec, RegistryEntry, compute_entry

    # int64 inputs are converted cleanly to contiguous float64 before calling TA-Lib
    int_prices = np.array([10, 12, 11, 13, 15, 14, 16, 18, 17, 19], dtype=np.int64)
    sma_entry = TALIB_REGISTRY["SMA"][0]
    sma_out = compute_entry(sma_entry, {"real": int_prices})["sma_6"]
    sma_ref = np.ascontiguousarray(talib.SMA(int_prices.astype(np.float64), timeperiod=6), dtype=np.float64)
    assert sma_out.dtype == np.float64 and sma_out.flags["C_CONTIGUOUS"]
    assert np.array_equal(sma_out, sma_ref, equal_nan=True)

    # Strided non-contiguous views are converted cleanly to contiguous float64
    base = _make_stage2a_ohlcv(120, seed=12)
    strided_real = base["real"][::2]
    assert not strided_real.flags["C_CONTIGUOUS"]
    macd_entry = TALIB_REGISTRY["MACD"][0]
    macd_out = compute_entry(macd_entry, {"real": strided_real})
    macd_raw = talib.MACD(
        np.ascontiguousarray(strided_real, dtype=np.float64), **dict(macd_entry.params)
    )
    for spec in macd_entry.outputs:
        arr = macd_out[spec.column]
        assert arr.dtype == np.float64 and arr.flags["C_CONTIGUOUS"]
        assert np.array_equal(
            arr, np.ascontiguousarray(macd_raw[spec.out_index], dtype=np.float64), equal_nan=True
        )

    # Error guards on invalid output arity / index
    dummy_in = {"real": np.ones(10, dtype=np.float64)}
    bad_single_idx = RegistryEntry("SMA", (("timeperiod", 6),), ("real",), (OutputSpec(1, "real", "x"),), 5)
    with pytest.raises(ValueError, match="invalid single output index"):
        compute_entry(bad_single_idx, dummy_in)

    bad_multi_idx = RegistryEntry(
        "MACD",
        (("fastperiod", 6), ("slowperiod", 12), ("signalperiod", 6)),
        ("real",),
        (OutputSpec(0, "macd", "a"), OutputSpec(2, "macdsignal", "b")),
        16,
    )
    monkeypatch.setattr(talib, "MACD", lambda *_a, **_kw: (np.ones(10), np.ones(10)))
    with pytest.raises(ValueError, match="output index 2 out of range"):
        compute_entry(bad_multi_idx, dummy_in)

    monkeypatch.setattr(talib, "MACD", lambda *_a, **_kw: np.ones(10))
    with pytest.raises(ValueError, match="expected 3 outputs, got single"):
        compute_entry(macd_entry, dummy_in)

    monkeypatch.setattr(talib, "SMA", lambda *_a, **_kw: (np.ones(10), np.ones(10)))
    with pytest.raises(ValueError, match="expected single ndarray output, got tuple of 2"):
        compute_entry(sma_entry, dummy_in)


# ---------------------------------------------------------------------------
# Stage 2b: Gate 1/2, features.py, build.py, cli.py (build)
# ---------------------------------------------------------------------------


def _make_stage2b_md(
    name: str = "demo_feat",
    *,
    timeframe: str = "5m",
    periods: list[int] | None = None,
    depends_on: list[str] | None = None,
    outputs: list[str] | None = None,
    warmup_bars: int = 24,
    note: str | None = "zero denom returns 0.0",
    extra_yaml: str = "",
) -> str:
    p_list = [24] if periods is None else periods
    d_list = ["mid_close"] if depends_on is None else depends_on
    o_list = [name] if outputs is None else outputs
    deg_block = f'degenerate_fill:\n  note: "{note}"\n' if note is not None else "degenerate_fill: {}\n"
    return (
        "```yaml\n"
        f'name: "{name}"\n'
        f'timeframe: "{timeframe}"\n'
        f"periods: {json.dumps(p_list)}\n"
        f"depends_on: {json.dumps(d_list)}\n"
        f"outputs: {json.dumps(o_list)}\n"
        f"warmup_bars: {warmup_bars}\n"
        f"{deg_block}"
        f"{extra_yaml}"
        "```\n\n"
        "## Math\nDemo.\n"
    )


def _make_stage2b_py(
    body: str,
    *,
    name: str = "demo_feat",
    timeframe: str = "5m",
    periods: list[int] | None = None,
    depends_on: list[str] | None = None,
    outputs: list[str] | None = None,
    warmup_bars: int = 24,
    imports: str = "import numpy as np\nimport pandas as pd\n",
) -> str:
    p_list = [24] if periods is None else periods
    d_list = ["mid_close"] if depends_on is None else depends_on
    o_list = [name] if outputs is None else outputs
    return (
        f"{imports}\n"
        "META = {\n"
        f'    "name": {name!r},\n'
        f'    "timeframe": {timeframe!r},\n'
        f'    "periods": {p_list!r},\n'
        f'    "depends_on": {d_list!r},\n'
        f'    "outputs": {o_list!r},\n'
        f'    "warmup_bars": {warmup_bars!r},\n'
        "}\n\n"
        "def compute(df):\n"
        f"{body}\n"
    )


def _make_stage2b_dirs(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path, Path]:
    raw_dir = tmp_path / "raw_parquet"
    wide_dir = tmp_path / "wide_parquet"
    duckdb_dir = tmp_path / "duckdb"
    blind_rep_dir = tmp_path / "blind_reports"
    ws_dir = tmp_path / "workspace"
    req_lock = tmp_path / "requirements.lock"
    for d in (raw_dir, wide_dir, duckdb_dir, blind_rep_dir, ws_dir / "custom_features"):
        d.mkdir(parents=True, exist_ok=True)
    req_lock.write_text("numpy==2.0.0\n", encoding="utf-8")
    return raw_dir, wide_dir, duckdb_dir, blind_rep_dir, ws_dir, req_lock


def _make_stage2b_config(tmp_path: Path, par_url: str = FAKE_NEW_URL) -> tuple[Path, Config, Path, Path]:
    from data_layer.config import OciConfig, PathsConfig

    raw_dir, wide_dir, duckdb_dir, blind_rep_dir, ws_dir, req_lock = _make_stage2b_dirs(tmp_path)
    cfg = Config(
        oci=OciConfig(par_url=par_url, backup_prefix="quant_v2_backup/"),
        paths=PathsConfig(
            raw_parquet_dir=raw_dir,
            wide_parquet_dir=wide_dir,
            duckdb_dir=duckdb_dir,
            blind_reports_dir=blind_rep_dir,
        ),
    )
    cfg_path = tmp_path / "config.yml"
    cfg_path.write_text(
        "oci:\n"
        f'  par_url: "{par_url}"\n'
        '  backup_prefix: "quant_v2_backup/"\n'
        "paths:\n"
        f'  raw_parquet_dir: "{raw_dir}"\n'
        f'  wide_parquet_dir: "{wide_dir}"\n'
        f'  duckdb_dir: "{duckdb_dir}"\n'
        f'  blind_reports_dir: "{blind_rep_dir}"\n',
        encoding="utf-8",
    )
    return cfg_path, cfg, ws_dir, req_lock


def test_gate1_line_budget() -> None:
    import inspect

    from data_layer import gates

    visitor_lines = len(inspect.getsourcelines(gates._Gate1Visitor)[0])
    prescan_lines = len(inspect.getsourcelines(gates._prescan_forbidden_text)[0])
    assert visitor_lines <= 120, f"_Gate1Visitor has {visitor_lines} lines (>120)"
    assert prescan_lines <= 10, f"_prescan_forbidden_text has {prescan_lines} lines (>10)"
    assert visitor_lines + prescan_lines <= 130


@pytest.mark.parametrize(
    ("label", "code"),
    [
        ("blind_comment", "# avoid blind_spot\ndef compute(df):\n    return df\n"),
        ("dump_trades_comment", "# never --dump-trades\ndef compute(df):\n    return df\n"),
        ("from_numpy_empty_alias", "from numpy import empty as e\ndef compute(df):\n    return e(5)\n"),
        ("memmap_attr", "import numpy as np\ndef compute(df):\n    return np.memmap('x')\n"),
        ("datasource_attr", "import numpy as np\ndef compute(df):\n    return np.DataSource()\n"),
        ("npyio_import", "from numpy.lib import npyio\ndef compute(df):\n    return npyio\n"),
        ("talib_maxindex", "import talib\ndef compute(df):\n    return talib.MAXINDEX(df['mid_close'])\n"),
        (
            "talib_maxindex_alias",
            "from talib import MAXINDEX as mi\ndef compute(df):\n    return mi(df['mid_close'])\n",
        ),
        ("talib_abstract", "import talib.abstract\ndef compute(df):\n    return df\n"),
        ("talib_set_unstable", "import talib\ndef compute(df):\n    return talib.set_unstable_period('EMA', 10)\n"),
        ("cumsum", "def compute(df):\n    return df['mid_close'].cumsum()\n"),
        ("resample_last", "def compute(df):\n    return df.resample('1h').last()\n"),
        ("shift_neg_pos", "def compute(df):\n    return df['mid_close'].shift(-1)\n"),
        ("shift_neg_kw", "def compute(df):\n    return df['mid_close'].shift(periods=-1)\n"),
        ("shift_var", "def compute(df):\n    k = 1\n    return df['mid_close'].shift(k)\n"),
        ("diff_neg_kw", "def compute(df):\n    return df['mid_close'].diff(periods=-1)\n"),
        ("pct_change_neg_kw", "def compute(df):\n    return df['mid_close'].pct_change(periods=-1)\n"),
        ("rolling_center", "def compute(df):\n    return df['mid_close'].rolling(24, center=True).mean()\n"),
        ("neg_step_slice", "def compute(df):\n    return df['mid_close'][::-1]\n"),
        ("dunder_attr", "def compute(df):\n    return df.__class__\n"),
        ("read_csv", "import pandas as pd\ndef compute(df):\n    return pd.read_csv('a.csv')\n"),
        ("to_csv", "def compute(df):\n    return df.to_csv('a.csv')\n"),
        ("np_save", "import numpy as np\ndef compute(df):\n    return np.save('a', df)\n"),
        ("np_loadtxt", "import numpy as np\ndef compute(df):\n    return np.loadtxt('a')\n"),
        ("fillna_method", "def compute(df):\n    return df.fillna(method='bfill')\n"),
        ("open_builtin", "def compute(df):\n    return open('x')\n"),
        ("eval_builtin", "def compute(df):\n    return eval('1+1')\n"),
        ("getattr_builtin", "def compute(df):\n    return getattr(df, 'values')\n"),
        ("import_star", "from numpy import *\ndef compute(df):\n    return df\n"),
        ("relative_import", "from . import helper\ndef compute(df):\n    return df\n"),
        ("random_call", "import numpy as np\ndef compute(df):\n    return np.random.default_rng(1)\n"),
        ("bad_import_os", "import os\ndef compute(df):\n    return df\n"),
    ],
)
def test_gate1_red_cases(label: str, code: str) -> None:
    from data_layer.gates import check_gate1

    res = check_gate1(code)
    assert not res.ok, f"expected gate_1 failure for {label}"
    assert res.failed_gate == "gate_1", f"expected gate_1 for {label}, got {res.failed_gate}"


def test_gate1_ast_node_limit_and_legal_positives() -> None:
    from data_layer.gates import check_gate1

    bloated = "def compute(df):\n" + "    x = 1 + 2\n" * 80 + "    return df\n"
    res_bloat = check_gate1(bloated)
    assert not res_bloat.ok and res_bloat.failed_gate == "gate_1"
    assert "300" in (res_bloat.reason or "")

    legal = (
        "import math\n"
        "import numpy as np\n"
        "import pandas as pd\n"
        "import talib\n\n"
        "def compute(df):\n"
        "    arr = np.frombuffer(b'12345678', dtype=np.float64)\n"
        "    out = np.full(len(df), np.nan, dtype=np.float64)\n"
        "    s = df['mid_close'].rolling(24, min_periods=24).mean().shift(1)\n"
        "    _ = s.to_numpy()\n"
        "    _ = s.to_frame()\n"
        "    _ = s.to_dict()\n"
        "    _ = s.to_list()\n"
        "    _ = math.isfinite(float(arr[0]))\n"
        "    return pd.DataFrame({'demo_feat': out}, index=df.index)\n"
    )
    res_ok = check_gate1(legal)
    assert res_ok.ok, f"expected legal positive to pass, got {res_ok.reason}"


def test_gate2_red_cases_and_symlink_unpaired(tmp_path: Path) -> None:
    from data_layer.gates import GateValidationError, check_gate2, validate_custom_features_dir
    from data_layer.talib_registry import all_column_names

    talib_cols = frozenset(all_column_names())
    ok_body = (
        "    out = df['mid_close'].rolling(24).mean()\n"
        "    return pd.DataFrame({'demo_feat': out}, index=df.index)"
    )

    # Duplicate keys inside VALID _MD_KEYS (top-level, nested, list-in-mapping)
    ok_py = _make_stage2b_py(ok_body)
    dup_mds = [
        _make_stage2b_md().replace("periods: [24]\n", "periods: [24]\nperiods: [24]\n"),
        _make_stage2b_md().replace(
            'degenerate_fill:\n  note: "zero denom returns 0.0"\n',
            'degenerate_fill:\n  note: "a"\n  note: "b"\n',
        ),
        _make_stage2b_md().replace(
            'degenerate_fill:\n  note: "zero denom returns 0.0"\n',
            'degenerate_fill:\n  note: "ok"\n  items: [{a: 1, a: 2}]\n',
        ),
    ]
    for dup_md in dup_mds:
        r_dup = check_gate2(dup_md, ok_py, feature_name="demo_feat", existing_talib_cols=talib_cols)
        assert not r_dup.ok and r_dup.failed_gate == "md_schema"
        assert "duplicate" in (r_dup.reason or "").lower(), f"unexpected reason: {r_dup.reason!r}"

    # Anchor / alias / merge key << inside VALID _MD_KEYS (assert exact rejection reason)
    yaml_cases = [
        (_make_stage2b_md().replace("periods: [24]\n", "periods: &a [24]\n"), "anchor"),
        (_make_stage2b_md().replace("periods: [24]\n", "periods: *a\n"), "alias"),
        (
            _make_stage2b_md().replace(
                'degenerate_fill:\n  note: "zero denom returns 0.0"\n',
                'degenerate_fill:\n  note: "ok"\n  <<: {x: 1}\n',
            ),
            "merge",
        ),
    ]
    for md_bad, needle in yaml_cases:
        r = check_gate2(md_bad, ok_py, feature_name="demo_feat", existing_talib_cols=talib_cols)
        assert not r.ok and r.failed_gate == "md_schema"
        assert needle in (r.reason or "").lower(), f"expected {needle!r} in {r.reason!r}"

    # Unquoted YAML reserved word
    md_res = _make_stage2b_md().replace('name: "demo_feat"', "name: on")
    r_res = check_gate2(md_res, ok_py, feature_name="demo_feat", existing_talib_cols=talib_cols)
    assert not r_res.ok and r_res.failed_gate == "md_schema"
    assert "unquoted" in (r_res.reason or "").lower(), f"unexpected reason: {r_res.reason!r}"

    # Missing / empty degenerate_fill.note
    for bad_note in (None, "", "   "):
        md_n = _make_stage2b_md(note=bad_note)
        r = check_gate2(md_n, ok_py, feature_name="demo_feat", existing_talib_cols=talib_cols)
        assert not r.ok and r.failed_gate == "md_schema"

    # META 6 keys mismatch including True vs 1
    md_true = _make_stage2b_md(warmup_bars=1)
    py_bool = _make_stage2b_py(ok_body, warmup_bars=True)
    r_bool = check_gate2(md_true, py_bool, feature_name="demo_feat", existing_talib_cols=talib_cols)
    assert not r_bool.ok and r_bool.failed_gate == "meta_mismatch"

    # Bad names: 0x1f / on / _1h / collision with base / talib / custom
    for bad_name in ("0x1f", "on", "foo_1h", "mid_close", "rsi_12"):
        r = check_gate2(
            _make_stage2b_md(name=bad_name),
            _make_stage2b_py(ok_body, name=bad_name),
            feature_name=bad_name,
            existing_talib_cols=talib_cols,
        )
        assert not r.ok and r.failed_gate == "gate_2", f"expected failure for name={bad_name}"

    r_col = check_gate2(
        _make_stage2b_md(name="dup_feat"),
        _make_stage2b_py(ok_body, name="dup_feat"),
        feature_name="dup_feat",
        existing_talib_cols=talib_cols,
        existing_custom_cols=frozenset({"dup_feat"}),
    )
    assert not r_col.ok and r_col.failed_gate == "gate_2"

    # depends_on: ts, symbol, custom, *_1h on 1h
    for tf, deps in [
        ("5m", ["ts"]),
        ("5m", ["symbol"]),
        ("5m", ["other_custom"]),
        ("1h", ["rsi_12_1h"]),
    ]:
        r = check_gate2(
            _make_stage2b_md(timeframe=tf, depends_on=deps),
            _make_stage2b_py(ok_body, timeframe=tf, depends_on=deps),
            feature_name="demo_feat",
            existing_talib_cols=talib_cols,
        )
        assert not r.ok and r.failed_gate == "gate_2", f"expected fail for tf={tf}, deps={deps}"

    # talib non-period kwarg & invalid period (assert specific reason, not false signature error)
    talib_neg_cases = [
        (
            "    out = talib.BBANDS(df['mid_close'], timeperiod=24, nbdevup=3.0)[0]\n"
            "    return pd.DataFrame({'demo_feat': out}, index=df.index)",
            "nbdevup",
        ),
        (
            "    out = talib.RSI(df['mid_close'], timeperiod=10)\n"
            "    return pd.DataFrame({'demo_feat': out}, index=df.index)",
            "periods",
        ),
        (
            "    out = talib.RSI(df['mid_close'], 10)\n"
            "    return pd.DataFrame({'demo_feat': out}, index=df.index)",
            "positional period",
        ),
    ]
    for body, needle in talib_neg_cases:
        r = check_gate2(
            _make_stage2b_md(),
            _make_stage2b_py(body, imports="import pandas as pd\nimport talib\n"),
            feature_name="demo_feat",
            existing_talib_cols=talib_cols,
        )
        assert not r.ok and r.failed_gate == "gate_2"
        assert needle in (r.reason or "").lower(), f"expected {needle!r} in {r.reason!r}"

    # ewm: adjust=True, alpha=, com=, halflife=, span=10
    for body in (
        "    return pd.DataFrame({'demo_feat': df['mid_close'].ewm(span=24, adjust=True).mean()}, index=df.index)",
        "    return pd.DataFrame({'demo_feat': df['mid_close'].ewm(alpha=0.2, adjust=False).mean()}, index=df.index)",
        "    return pd.DataFrame({'demo_feat': df['mid_close'].ewm(com=5, adjust=False).mean()}, index=df.index)",
        "    return pd.DataFrame({'demo_feat': df['mid_close'].ewm(halflife=5, adjust=False).mean()}, index=df.index)",
        "    return pd.DataFrame({'demo_feat': df['mid_close'].ewm(span=10, adjust=False).mean()}, index=df.index)",
    ):
        r = check_gate2(
            _make_stage2b_md(),
            _make_stage2b_py(body),
            feature_name="demo_feat",
            existing_talib_cols=talib_cols,
        )
        assert not r.ok and r.failed_gate == "gate_2"

    # shift(k > warmup_bars) and warmup_bars > 720
    r_sh = check_gate2(
        _make_stage2b_md(warmup_bars=5),
        _make_stage2b_py("    return pd.DataFrame({'demo_feat': df['mid_close'].shift(6)}, index=df.index)",
                         warmup_bars=5),
        feature_name="demo_feat",
        existing_talib_cols=talib_cols,
    )
    assert not r_sh.ok and r_sh.failed_gate == "gate_2"

    r_wu = check_gate2(
        _make_stage2b_md(warmup_bars=721),
        _make_stage2b_py(ok_body, warmup_bars=721),
        feature_name="demo_feat",
        existing_talib_cols=talib_cols,
    )
    assert not r_wu.ok and r_wu.failed_gate == "gate_2"

    # Unpaired .md / .py
    unpaired = tmp_path / "unpaired"
    unpaired.mkdir()
    (unpaired / "lonely.md").write_text(_make_stage2b_md(name="lonely"), encoding="utf-8")
    with pytest.raises(GateValidationError, match="unpaired"):
        validate_custom_features_dir(unpaired, existing_talib_cols=talib_cols)

    # Symlink file & dir
    sym_dir = tmp_path / "sym_custom"
    sym_dir.symlink_to(unpaired)
    with pytest.raises(GateValidationError, match="symlink"):
        validate_custom_features_dir(sym_dir, existing_talib_cols=talib_cols)

    real_dir = tmp_path / "real_custom"
    real_dir.mkdir()
    ext = tmp_path / "ext.py"
    ext.write_text(ok_py, encoding="utf-8")
    (real_dir / "demo_feat.md").write_text(_make_stage2b_md(), encoding="utf-8")
    (real_dir / "demo_feat.py").symlink_to(ext)
    with pytest.raises(GateValidationError, match="symlink"):
        validate_custom_features_dir(real_dir, existing_talib_cols=talib_cols)


def test_features_asof_oracle_physical_order_and_nan_null(tmp_path: Path) -> None:
    from data_layer.duckdb_util import open_duckdb
    from data_layer.features import build_features
    from data_layer.talib_registry import all_column_names
    from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

    # >= 1000 5m bars (4 days = 1152 5m bars, 96 1h bars) to catch ASOF reordering without ORDER BY m.ts
    tbl = make_raw_1m(
        symbols=("EUR_USD",),
        start="2020-06-28 00:00:00",
        n_minutes=4 * 24 * 60,
        seed=2026,
    )
    raw_p = _write_table(tbl, tmp_path / "eur.parquet")
    wide_dir = tmp_path / "wide"
    res = build_features([raw_p], ["EUR_USD"], wide_parquet_dir=wide_dir)

    assert not (wide_dir / "wide_5m.parquet").exists()
    assert not (wide_dir / "wide_1h.parquet").exists()
    assert res.rows_5m == 1152
    assert res.rows_1h == 96

    t5 = pq.read_table(res.features_5m_path)
    t1 = pq.read_table(res.features_1h_path)

    # Exact Arrow schema: string symbol, naive timestamp[us], all numeric double, no metadata
    assert t5.schema.metadata is None and t1.schema.metadata is None
    assert t5.schema.field("symbol").type == pa.string()
    assert t5.schema.field("ts").type == pa.timestamp("us") and t5.schema.field("ts").type.tz is None
    assert t1.schema.field("symbol").type == pa.string()
    assert t1.schema.field("ts").type == pa.timestamp("us") and t1.schema.field("ts").type.tz is None
    for tbl_x in (t5, t1):
        for col in tbl_x.column_names[2:]:
            assert pa.types.is_float64(tbl_x.schema.field(col).type)

    # features_5m has NO 1h base columns; features_1h has NO _1h suffix
    for base_c in BASE_NUMERIC_COLUMNS:
        assert f"{base_c}_1h" not in t5.column_names
    assert not any(c.endswith("_1h") for c in t1.column_names)
    assert len(t5.column_names) == 2 + 13 + len(all_column_names()) * 2
    assert len(t1.column_names) == 2 + 13 + len(all_column_names())

    # Physical row order check directly on Parquet ts column (NO ORDER BY ts!)
    ts5 = t5.column("ts").to_pylist()
    assert ts5 == sorted(ts5), "features_5m.parquet physical ts order is not ascending!"
    assert len(ts5) == len(set(ts5))

    # Brute-force oracle vs ASOF join for rsi_12_1h across every 5m bar
    ts1 = t1.column("ts").to_pylist()
    rsi1 = t1.column("rsi_12").to_pylist()
    rsi1_in_5 = t5.column("rsi_12_1h").to_pylist()
    for i, m_ts in enumerate(ts5):
        m_close = m_ts.replace(tzinfo=UTC).timestamp() + 300.0
        best_idx: int | None = None
        for j, h_ts in enumerate(ts1):
            if h_ts.replace(tzinfo=UTC).timestamp() + 3600.0 <= m_close:
                best_idx = j
        expected = None if best_idx is None else rsi1[best_idx]
        actual = rsi1_in_5[i]
        assert expected == actual, f"ASOF mismatch at {m_ts}: expected {expected}, got {actual}"

    # Verify exact boundary: 00:50 sees 23:00 (or NULL); 00:55/01:00/01:05 see 00:00
    by_ts = dict(zip(ts5, rsi1_in_5, strict=True))
    h1_by_ts = dict(zip(ts1, rsi1, strict=True))
    assert by_ts[datetime(2020, 6, 29, 0, 50)] == h1_by_ts[datetime(2020, 6, 28, 23, 0)]
    for minute in (55,):
        assert by_ts[datetime(2020, 6, 29, 0, minute)] == h1_by_ts[datetime(2020, 6, 29, 0, 0)]
    for minute in (0, 5):
        assert by_ts[datetime(2020, 6, 29, 1, minute)] == h1_by_ts[datetime(2020, 6, 29, 0, 0)]

    # NaN -> SQL NULL semantics
    assert t5.column("rsi_12").null_count > 0
    with open_duckdb() as con:
        q5 = str(res.features_5m_path).replace("'", "''")
        null_cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{q5}') WHERE rsi_12 IS NULL").fetchone()
        gt0_null = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{q5}') WHERE rsi_12 IS NULL AND rsi_12 > 0"
        ).fetchone()
        assert null_cnt is not None and int(null_cnt[0]) == t5.column("rsi_12").null_count
        assert gt0_null is not None and int(gt0_null[0]) == 0


def test_features_inf_not_masked_and_custom_5m_after_asof(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import talib

    from data_layer.features import FeatureError, build_features
    from data_layer.gates import validate_custom_features_dir
    from data_layer.talib_registry import all_column_names

    # Custom 1h feature + custom 5m feature depending on TA-Lib *_1h (must run AFTER ASOF)
    raw_dir, wide_dir, _, _, ws_dir, _ = _make_stage2b_dirs(tmp_path)
    cdir = ws_dir / "custom_features"
    (cdir / "feat_h1.md").write_text(
        _make_stage2b_md(name="feat_h1", timeframe="1h", periods=[], depends_on=["mid_close"], warmup_bars=1),
        encoding="utf-8",
    )
    (cdir / "feat_h1.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'feat_h1': df['mid_close'].shift(1)}, index=df.index)",
            name="feat_h1",
            timeframe="1h",
            periods=[],
            depends_on=["mid_close"],
            warmup_bars=1,
        ),
        encoding="utf-8",
    )
    (cdir / "feat_m5.md").write_text(
        _make_stage2b_md(name="feat_m5", timeframe="5m", periods=[], depends_on=["rsi_12_1h"], warmup_bars=1),
        encoding="utf-8",
    )
    (cdir / "feat_m5.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'feat_m5': df['rsi_12_1h'].shift(1)}, index=df.index)",
            name="feat_m5",
            timeframe="5m",
            periods=[],
            depends_on=["rsi_12_1h"],
            warmup_bars=1,
        ),
        encoding="utf-8",
    )
    customs = validate_custom_features_dir(cdir, existing_talib_cols=frozenset(all_column_names()))
    tbl = make_raw_1m(symbols=("EUR_USD",), start="2020-06-28 00:00:00", n_minutes=30 * 60)
    raw_p = _write_table(tbl, raw_dir / "eur.parquet")
    res = build_features([raw_p], ["EUR_USD"], wide_parquet_dir=wide_dir, custom_features=customs)
    t5 = pq.read_table(res.features_5m_path)
    t1 = pq.read_table(res.features_1h_path)
    assert "feat_h1" in t1.column_names and "feat_h1_1h" not in t1.column_names
    assert "feat_h1_1h" in t5.column_names and "feat_m5" in t5.column_names

    # Custom feature returning inf in 2025+ must NOT be masked and must report feature_name + symbol, no value/ts
    cdir_bad = tmp_path / "custom_bad"
    cdir_bad.mkdir()
    (cdir_bad / "bad_inf.md").write_text(
        _make_stage2b_md(name="bad_inf", timeframe="5m", periods=[], depends_on=["mid_close"], warmup_bars=0),
        encoding="utf-8",
    )
    (cdir_bad / "bad_inf.py").write_text(
        _make_stage2b_py(
            "    out = df['mid_close'].to_numpy().copy()\n"
            "    out[-1] = np.inf\n"
            "    return pd.DataFrame({'bad_inf': out}, index=df.index)",
            name="bad_inf",
            timeframe="5m",
            periods=[],
            depends_on=["mid_close"],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    bad_customs = validate_custom_features_dir(cdir_bad, existing_talib_cols=frozenset(all_column_names()))
    raw_2025 = _write_table(
        make_raw_1m(symbols=("GBP_USD",), start=f"{BLIND_START} 00:00:00", n_minutes=120),
        raw_dir / "gbp_2025.parquet",
    )
    with pytest.raises(FeatureError, match="bad_inf") as exc_info:
        build_features([raw_2025], ["GBP_USD"], wide_parquet_dir=tmp_path / "wide_bad", custom_features=bad_customs)
    msg = str(exc_info.value)
    assert "GBP_USD" in msg
    assert BLIND_START not in msg
    assert "inf" in msg.lower()

    # Built-in TA-Lib returning inf in 2025+ must NOT be masked or echo timestamp
    orig_rsi = talib.RSI

    def _bad_rsi(arr: np.ndarray, timeperiod: int = 14) -> np.ndarray:
        out = np.asarray(orig_rsi(arr, timeperiod=timeperiod), dtype=np.float64).copy()
        if len(out) > 0:
            out[-1] = float("inf")
        return out

    monkeypatch.setattr(talib, "RSI", _bad_rsi)
    with pytest.raises(FeatureError, match="rsi_") as exc_ta:
        build_features([raw_2025], ["GBP_USD"], wide_parquet_dir=tmp_path / "wide_bad2")
    ta_msg = str(exc_ta.value)
    assert "GBP_USD" in ta_msg
    assert BLIND_START not in ta_msg
    assert "inf" in ta_msg.lower()


def test_build_warmup_views_build_meta_and_empty_schemas(tmp_path: Path) -> None:
    from data_layer.build import run_build
    from data_layer.duckdb_util import open_duckdb
    from data_layer.features import build_features
    from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

    # Empty raw dir build must fail-fast at raw_validate; obtain empty schema from build_features([], [])
    _, cfg_empty, ws_empty, lock_empty = _make_stage2b_config(tmp_path / "empty_case")
    res_emp, code_emp = run_build(cfg_empty, workspace_root=ws_empty, git_hash="a" * 40,
                                  requirements_lock_path=lock_empty)
    assert code_emp == 1 and res_emp.status == "error" and res_emp.stage == "raw_validate"
    f_emp = build_features([], [], wide_parquet_dir=tmp_path / "wide_empty")
    emp_s5 = pq.read_schema(f_emp.features_5m_path)
    emp_s1 = pq.read_schema(f_emp.features_1h_path)

    # 2-minute raw (trimmed to 0 complete 5m / 1h bars) schema consistency
    p_2m = _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-01 00:00:00", n_minutes=2),
        tmp_path / "two_min.parquet",
    )
    f_2m = build_features([p_2m], ["EUR_USD"], wide_parquet_dir=tmp_path / "wide_2m")
    assert f_2m.rows_5m == 0 and f_2m.rows_1h == 0
    assert pq.read_schema(f_2m.features_5m_path).equals(emp_s5, check_metadata=True)
    assert pq.read_schema(f_2m.features_1h_path).equals(emp_s1, check_metadata=True)

    # Full warmup + train/blind split build
    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "full_case")
    # 2020-06-01 .. 2020-07-02 (31 days = 744 1h bars, plenty for ema_240 & adx_120_1h)
    raw_pre = make_raw_1m(symbols=("EUR_USD",), start="2020-06-01 00:00:00", n_minutes=31 * 24 * 60)
    raw_post = make_raw_1m(symbols=("EUR_USD",), start=f"{BLIND_START} 00:00:00", n_minutes=3 * 60, seed=99)
    _write_table(raw_pre, cfg.paths.raw_parquet_dir / "eur_2020.parquet")
    _write_table(raw_post, cfg.paths.raw_parquet_dir / "eur_2025.parquet")

    # Add 1h custom feature to verify catalog.yaml custom: uses _1h suffix
    (ws / "custom_features" / "c_h1.md").write_text(
        _make_stage2b_md(name="c_h1", timeframe="1h", periods=[], depends_on=["mid_close"], warmup_bars=1),
        encoding="utf-8",
    )
    (ws / "custom_features" / "c_h1.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'c_h1': df['mid_close'].shift(1)}, index=df.index)",
            name="c_h1",
            timeframe="1h",
            periods=[],
            depends_on=["mid_close"],
            warmup_bars=1,
        ),
        encoding="utf-8",
    )

    res, code = run_build(cfg, workspace_root=ws, git_hash="b" * 40, requirements_lock_path=lock)
    assert code == 0 and res.status == "ok" and res.build_id is not None

    # Non-empty schema matches empty schema + the single added 1h custom column
    full_s5 = pq.read_schema(cfg.paths.wide_parquet_dir / "features_5m.parquet")
    assert full_s5.metadata is None
    assert full_s5.remove(full_s5.get_field_index("c_h1_1h")).equals(emp_s5, check_metadata=True)
    assert full_s5.field("c_h1_1h").type == pa.float64()

    # features_5m.parquet contains ts < TRAIN_START; train view starts at TRAIN_START with non-NULL ema_240/adx_120_1h
    f5_path = str(cfg.paths.wide_parquet_dir / "features_5m.parquet").replace("'", "''")
    with open_duckdb() as con:
        min_raw = con.execute(f"SELECT MIN(ts) FROM read_parquet('{f5_path}')").fetchone()
        assert min_raw is not None and min_raw[0] < datetime.fromisoformat(TRAIN_START)

    with open_duckdb(cfg.paths.duckdb_dir / "train.duckdb", read_only=True) as con:
        first_row = con.execute(
            "SELECT ts, ema_240, adx_120_1h FROM features_5m ORDER BY ts LIMIT 1"
        ).fetchone()
        assert first_row is not None
        assert first_row[0] == datetime.fromisoformat(TRAIN_START)
        assert first_row[1] is not None and first_row[2] is not None
        max_train = con.execute("SELECT MAX(ts) FROM features_5m").fetchone()
        assert max_train is not None and max_train[0] < datetime.fromisoformat(BLIND_START)
        meta = con.execute("SELECT build_id FROM build_meta").fetchall()
        assert meta == [(res.build_id,)]

    with open_duckdb(cfg.paths.duckdb_dir / "blind.duckdb", read_only=True) as con:
        min_blind = con.execute("SELECT MIN(ts) FROM features_5m").fetchone()
        assert min_blind is not None and min_blind[0] >= datetime.fromisoformat(BLIND_START)

    # build_meta returns 0 rows when BUILD_ID is missing or 0 bytes
    bid_path = cfg.paths.wide_parquet_dir / "BUILD_ID"
    assert bid_path.read_text(encoding="utf-8") == res.build_id  # no trailing \n
    bid_path.unlink()
    with open_duckdb(cfg.paths.duckdb_dir / "train.duckdb", read_only=True) as con:
        assert con.execute("SELECT * FROM build_meta").fetchall() == []
    bid_path.write_text("", encoding="utf-8")
    with open_duckdb(cfg.paths.duckdb_dir / "train.duckdb", read_only=True) as con:
        assert con.execute("SELECT * FROM build_meta").fetchall() == []

    # catalog.yaml schema: 13 numeric base_columns, custom uses _1h suffix
    import yaml

    cat = yaml.safe_load((ws / "catalog.yaml").read_text(encoding="utf-8"))
    assert cat["base_columns"] == list(BASE_NUMERIC_COLUMNS)
    assert "symbol" not in cat["base_columns"] and "ts" not in cat["base_columns"]
    assert "c_h1_1h" in cat["custom"] and cat["custom"]["c_h1_1h"]["tf"] == "1h"


def test_build_id_5_elements_and_git_dirty_non_repo_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import talib

    from data_layer.build import run_build

    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "bid")
    p_raw = _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=300),
        cfg.paths.raw_parquet_dir / "eur.parquet",
    )

    r1, c1 = run_build(cfg, workspace_root=ws, git_hash="1" * 40, requirements_lock_path=lock)
    r2, c2 = run_build(cfg, workspace_root=ws, git_hash="1" * 40, requirements_lock_path=lock)
    assert c1 == 0 and c2 == 0 and r1.build_id == r2.build_id

    # 1. git_hash change
    r_git, _ = run_build(cfg, workspace_root=ws, git_hash="2" * 40, requirements_lock_path=lock)
    assert r_git.build_id != r1.build_id

    # 2. requirements.lock sha256 change
    lock.write_text("numpy==2.0.1\n", encoding="utf-8")
    r_lock, _ = run_build(cfg, workspace_root=ws, git_hash="1" * 40, requirements_lock_path=lock)
    assert r_lock.build_id != r1.build_id
    lock.write_text("numpy==2.0.0\n", encoding="utf-8")

    # 3. talib.__ta_version__ change (bytes)
    monkeypatch.setattr(talib, "__ta_version__", b"9.9.9 (Dec 25 2026)")
    r_ta, _ = run_build(cfg, workspace_root=ws, git_hash="1" * 40, requirements_lock_path=lock)
    assert r_ta.build_id != r1.build_id
    monkeypatch.undo()

    # 4. custom feature change
    (ws / "custom_features" / "f1.md").write_text(
        _make_stage2b_md(name="f1", periods=[], depends_on=["mid_close"], warmup_bars=1),
        encoding="utf-8",
    )
    (ws / "custom_features" / "f1.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'f1': df['mid_close'].shift(1)}, index=df.index)",
            name="f1",
            periods=[],
            depends_on=["mid_close"],
            warmup_bars=1,
        ),
        encoding="utf-8",
    )
    r_cus, _ = run_build(cfg, workspace_root=ws, git_hash="1" * 40, requirements_lock_path=lock)
    assert r_cus.build_id != r1.build_id

    # 5. raw logical fingerprint change
    _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=305),
        p_raw,
    )
    r_raw, _ = run_build(cfg, workspace_root=ws, git_hash="1" * 40, requirements_lock_path=lock)
    assert r_raw.build_id != r_cus.build_id

    # Non-repo cwd git check (clean tiny repo vs dirty repo)
    fake_repo = tmp_path / "fake_repo"
    (fake_repo / "data_layer").mkdir(parents=True)
    (fake_repo / "data_layer" / "__init__.py").write_text("", encoding="utf-8")
    subprocess.run(["git", "init"], cwd=fake_repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@t.local"], cwd=fake_repo, check=True)
    subprocess.run(["git", "config", "user.name", "t"], cwd=fake_repo, check=True)
    # No commit yet -> must fail
    outside = tmp_path / "outside_cwd"
    outside.mkdir()
    monkeypatch.chdir(outside)
    r_no_commit, code_nc = run_build(cfg, repo_root=fake_repo, workspace_root=ws, requirements_lock_path=lock)
    assert code_nc != 0 and r_no_commit.status == "error"

    # Commit -> succeeds even from non-repo cwd
    subprocess.run(["git", "add", "data_layer/__init__.py"], cwd=fake_repo, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=fake_repo, check=True, capture_output=True)
    r_clean, code_cl = run_build(cfg, repo_root=fake_repo, workspace_root=ws, requirements_lock_path=lock)
    assert code_cl == 0 and r_clean.status == "ok"

    # Dirty data_layer/ -> blocked even from non-repo cwd
    (fake_repo / "data_layer" / "__init__.py").write_text("# dirty\n", encoding="utf-8")
    r_dirty, code_dt = run_build(cfg, repo_root=fake_repo, workspace_root=ws, requirements_lock_path=lock)
    assert code_dt != 0 and r_dirty.status == "error"


def test_build_failure_deletes_old_build_id_and_preserves_blind_inode_mtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import data_layer.build as build_mod
    from data_layer.build import run_build

    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "fail")
    _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=300),
        cfg.paths.raw_parquet_dir / "eur.parquet",
    )
    res_ok, code_ok = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code_ok == 0 and res_ok.build_id is not None

    blind_db = cfg.paths.duckdb_dir / "blind.duckdb"
    bid_path = cfg.paths.wide_parquet_dir / "BUILD_ID"
    st_before = blind_db.stat()
    assert bid_path.exists()

    # Rebuild succeeds and preserves blind.duckdb inode & mtime
    res_ok2, code_ok2 = run_build(cfg, workspace_root=ws, git_hash="c" * 40, requirements_lock_path=lock)
    assert code_ok2 == 0 and res_ok2.build_id != res_ok.build_id
    st_after = blind_db.stat()
    assert st_after.st_ino == st_before.st_ino
    assert st_after.st_mtime_ns == st_before.st_mtime_ns

    # Late failure AFTER step 4 (e.g. during catalog write): old BUILD_ID deleted and NOT rewritten
    orig_write_catalog = build_mod._write_catalog

    def _boom_catalog(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated catalog disk error")

    monkeypatch.setattr(build_mod, "_write_catalog", _boom_catalog)
    res_late, code_late = run_build(cfg, workspace_root=ws, git_hash="d" * 40, requirements_lock_path=lock)
    assert code_late != 0 and res_late.status == "error"
    assert not bid_path.exists(), "BUILD_ID must be deleted and not rewritten after late failure"
    assert blind_db.stat().st_ino == st_before.st_ino
    assert blind_db.stat().st_mtime_ns == st_before.st_mtime_ns
    monkeypatch.setattr(build_mod, "_write_catalog", orig_write_catalog)

    # Restore valid BUILD_ID, then test cross-layer dropped symbol blocked
    res_ok3, code_ok3 = run_build(cfg, workspace_root=ws, git_hash="e" * 40, requirements_lock_path=lock)
    assert code_ok3 == 0 and bid_path.exists()

    from data_layer.features import FeaturesResult

    def _drop_symbol(
        raw_files: object, symbols: object, *, wide_parquet_dir: Path, **_kw: object
    ) -> FeaturesResult:
        # Write 5m/1h .tmp containing only EUR_USD while raw has EUR_USD + GBP_USD
        f5 = wide_parquet_dir / "features_5m.parquet.tmp"
        f1 = wide_parquet_dir / "features_1h.parquet.tmp"
        small = pa.table({"symbol": pa.array(["EUR_USD"], type=pa.string())})
        pq.write_table(small, f5)
        pq.write_table(small, f1)
        return FeaturesResult(["EUR_USD"], ["EUR_USD"], 1, 1, 1, 1, f5, f1)

    _write_table(
        make_raw_1m(symbols=("GBP_USD",), start="2020-06-29 00:00:00", n_minutes=300),
        cfg.paths.raw_parquet_dir / "gbp.parquet",
    )
    monkeypatch.setattr(build_mod, "build_features", _drop_symbol)
    res_drop, code_drop = run_build(cfg, workspace_root=ws, git_hash="f" * 40, requirements_lock_path=lock)
    assert code_drop == 1 and res_drop.status == "error"
    assert bid_path.exists()
    assert bid_path.read_text(encoding="utf-8") == res_ok3.build_id
    assert blind_db.stat().st_ino == st_before.st_ino
    assert blind_db.stat().st_mtime_ns == st_before.st_mtime_ns
    assert not (cfg.paths.wide_parquet_dir / "features_5m.parquet.tmp").exists()
    assert not (cfg.paths.wide_parquet_dir / "features_1h.parquet.tmp").exists()


def test_build_flock_concurrent_fast_fail(tmp_path: Path) -> None:
    import fcntl

    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "lock")
    lock_file = cfg.paths.wide_parquet_dir / "build.lock"
    with lock_file.open("a+b") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Child process attempts build while parent holds exclusive flock (measure run_build after imports)
        code = (
            "import time; "
            "from pathlib import Path; "
            "from data_layer.config import load_config; "
            "from data_layer.build import run_build; "
            f"cfg = load_config(Path({str(tmp_path / 'lock' / 'config.yml')!r})); "
            "t0 = time.monotonic(); "
            f"res, ec = run_build(cfg, workspace_root=Path({str(ws)!r}), "
            f"git_hash={'a' * 40!r}, requirements_lock_path=Path({str(lock)!r})); "
            "dt = time.monotonic() - t0; "
            "assert dt < 2.0, f'flock did not fail fast: {dt:.2f}s'; "
            "assert ec == 2 and res.status == 'error' and 'lock' in (res.reason or '').lower()"
        )
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
        assert proc.returncode == 0, f"stderr={proc.stderr}"


def test_cli_build_6_key_json_and_rejects_par_url_token(tmp_path: Path) -> None:
    from data_layer.config import REPO_ROOT

    for flag in ("--par-url", "--token"):
        proc = subprocess.run(
            [sys.executable, "-m", "data_layer.cli", "build", flag, FAKE_NEW_URL],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 2
        assert "objectstorage" not in proc.stderr
        assert "objectstorage" not in proc.stdout

    # Run CLI build against a clean scratch git clone + local WIP commit + temp 4 dirs
    import shutil

    scratch = tmp_path / "scratch_repo"
    subprocess.run(["git", "clone", str(REPO_ROOT), str(scratch)], check=True, capture_output=True)
    for fname in ("aggregate.py", "gates.py", "features.py", "build.py", "cli.py"):
        shutil.copy2(REPO_ROOT / "data_layer" / fname, scratch / "data_layer" / fname)
    subprocess.run(["git", "config", "user.email", "t@t.local"], cwd=scratch, check=True)
    subprocess.run(["git", "config", "user.name", "t"], cwd=scratch, check=True)
    subprocess.run(
        [
            "git",
            "add",
            "data_layer/aggregate.py",
            "data_layer/gates.py",
            "data_layer/features.py",
            "data_layer/build.py",
            "data_layer/cli.py",
        ],
        cwd=scratch,
        check=True,
    )
    subprocess.run(
        ["git", "commit", "--allow-empty", "-m", "WIP: stage 2b"],
        cwd=scratch,
        check=True,
        capture_output=True,
    )
    cfg_path, cfg, _, _ = _make_stage2b_config(tmp_path / "cli_case")
    _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=300),
        cfg.paths.raw_parquet_dir / "eur.parquet",
    )
    env = os.environ.copy()
    env["QUANT_CONFIG"] = str(cfg_path)
    proc_ok = subprocess.run(
        [sys.executable, "-m", "data_layer.cli", "build"],
        cwd=scratch,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc_ok.returncode == 0, f"stdout={proc_ok.stdout} stderr={proc_ok.stderr}"
    payload = json.loads(proc_ok.stdout, parse_constant=lambda c: (_ for _ in ()).throw(ValueError(c)))
    assert set(payload.keys()) == {"status", "build_id", "catalog_path", "stage", "warnings", "reason"}
    assert payload["status"] == "ok"
    bid_text = (cfg.paths.wide_parquet_dir / "BUILD_ID").read_text(encoding="utf-8")
    import re

    assert re.fullmatch(r"[0-9a-f]{12}", str(payload["build_id"]))
    assert payload["stage"] is None and payload["reason"] is None and payload["warnings"] == []
    assert bid_text == payload["build_id"]
    assert not bid_text.endswith("\n")
    assert len(bid_text) == 12
    stderr_lines = proc_ok.stderr.splitlines()
    feat_lines = [ln for ln in stderr_lines if ln.startswith("[features] symbol=")]
    assert len(feat_lines) == 1 and "symbol=EUR_USD" in feat_lines[0], f"stderr={proc_ok.stderr!r}"
    extra_lines = [ln for ln in stderr_lines if not ln.startswith("[features] symbol=")]
    assert extra_lines == [], f"unexpected stderr lines: {extra_lines!r}"
    assert "2020-06-29" not in proc_ok.stderr
    assert "objectstorage" not in proc_ok.stdout and "objectstorage" not in proc_ok.stderr


@pytest.mark.parametrize(
    ("label", "code"),
    [
        ("shift_kwargs_neg", "def compute(df):\n    return df['mid_close'].shift(**{'periods': -1})\n"),
        ("diff_kwargs_neg", "def compute(df):\n    return df['mid_close'].diff(**{'periods': -1})\n"),
        ("pct_kwargs_neg", "def compute(df):\n    return df['mid_close'].pct_change(**{'periods': -1})\n"),
        ("rolling_pos_center", "def compute(df):\n    return df['mid_close'].rolling(24, 24, True).mean()\n"),
        (
            "rolling_kwargs_center",
            "def compute(df):\n    return df['mid_close'].rolling(24, **{'center': True}).mean()\n",
        ),
        ("rolling_kwargs_window", "def compute(df):\n    return df['mid_close'].rolling(**{'window': 10}).mean()\n"),
        ("fillna_kwargs_method", "def compute(df):\n    return df.fillna(**{'method': 'bfill'})\n"),
        ("slice_var_neg", "def compute(df):\n    s = -1\n    return df['mid_close'][::s]\n"),
        ("slice_expr_neg", "def compute(df):\n    return df['mid_close'][::0 - 1]\n"),
        ("slice_zero", "def compute(df):\n    return df['mid_close'][::0]\n"),
        ("slice_bool", "def compute(df):\n    return df['mid_close'][::True]\n"),
    ],
)
def test_gate1_bypass_regressions(label: str, code: str) -> None:
    from data_layer.gates import check_gate1

    res = check_gate1(code)
    assert not res.ok, f"expected gate_1 failure for {label}"
    assert res.failed_gate == "gate_1", f"got {res.failed_gate} for {label}"
    assert res.reason is not None and res.reason.strip() != ""


def test_gate2_positive_cases_and_call_bypasses() -> None:
    from data_layer.gates import check_gate2
    from data_layer.talib_registry import all_column_names

    talib_cols = frozenset(all_column_names())
    positives = [
        (
            "rsi_kw",
            "p_rsi_kw",
            _make_stage2b_md(name="p_rsi_kw", periods=[12], warmup_bars=12),
            _make_stage2b_py(
                "    out = talib.RSI(df['mid_close'], timeperiod=12)\n"
                "    return pd.DataFrame({'p_rsi_kw': out}, index=df.index)",
                name="p_rsi_kw",
                periods=[12],
                warmup_bars=12,
                imports="import pandas as pd\nimport talib\n",
            ),
        ),
        (
            "rsi_pos",
            "p_rsi_pos",
            _make_stage2b_md(name="p_rsi_pos", periods=[12], warmup_bars=12),
            _make_stage2b_py(
                "    out = talib.RSI(df['mid_close'], 12)\n"
                "    return pd.DataFrame({'p_rsi_pos': out}, index=df.index)",
                name="p_rsi_pos",
                periods=[12],
                warmup_bars=12,
                imports="import pandas as pd\nimport talib\n",
            ),
        ),
        (
            "macd_kw",
            "p_macd",
            _make_stage2b_md(name="p_macd", periods=[12, 24], warmup_bars=34),
            _make_stage2b_py(
                "    m, _s, _h = talib.MACD(df['mid_close'], fastperiod=12, slowperiod=24, signalperiod=12)\n"
                "    return pd.DataFrame({'p_macd': m}, index=df.index)",
                name="p_macd",
                periods=[12, 24],
                warmup_bars=34,
                imports="import pandas as pd\nimport talib\n",
            ),
        ),
        (
            "from_talib_rsi",
            "p_from_rsi",
            _make_stage2b_md(name="p_from_rsi", periods=[12], warmup_bars=12),
            _make_stage2b_py(
                "    out = RSI(df['mid_close'], timeperiod=12)\n"
                "    return pd.DataFrame({'p_from_rsi': out}, index=df.index)",
                name="p_from_rsi",
                periods=[12],
                warmup_bars=12,
                imports="import pandas as pd\nfrom talib import RSI\n",
            ),
        ),
        (
            "ewm_rolling_shift",
            "p_ewm",
            _make_stage2b_md(name="p_ewm", periods=[24], warmup_bars=25),
            _make_stage2b_py(
                "    a = df['mid_close'].ewm(span=24, adjust=False, min_periods=24, ignore_na=True).mean()\n"
                "    b = df['mid_close'].rolling(24, min_periods=24).mean().shift(1)\n"
                "    return pd.DataFrame({'p_ewm': a - b}, index=df.index)",
                name="p_ewm",
                periods=[24],
                warmup_bars=25,
            ),
        ),
        (
            "empty_periods_h1_dep",
            "p_h1dep",
            _make_stage2b_md(name="p_h1dep", periods=[], depends_on=["rsi_12_1h"], warmup_bars=0),
            _make_stage2b_py(
                "    return pd.DataFrame({'p_h1dep': df['rsi_12_1h'] * 2.0}, index=df.index)",
                name="p_h1dep",
                periods=[],
                depends_on=["rsi_12_1h"],
                warmup_bars=0,
            ),
        ),
    ]
    for label, feat_name, md_t, py_t in positives:
        r = check_gate2(md_t, py_t, feature_name=feat_name, existing_talib_cols=talib_cols)
        assert r.ok, f"expected gate_2 pass for {label}, got {r.failed_gate}: {r.reason}"

    bad_calls = [
        (
            "    return pd.DataFrame({'demo_feat': df['mid_close'].shift(**{'periods': 1})}, index=df.index)",
            "**kwargs",
        ),
        (
            "    return pd.DataFrame({'demo_feat': df['mid_close'].rolling(**{'window': 10}).mean()}, index=df.index)",
            "**kwargs",
        ),
        (
            "    return pd.DataFrame({'demo_feat': df['mid_close'].rolling(24, 24, True).mean()}, index=df.index)",
            "center",
        ),
        (
            "    return pd.DataFrame({'demo_feat': df['mid_close'].rolling().mean()}, index=df.index)",
            "window",
        ),
    ]
    for body, needle in bad_calls:
        r = check_gate2(
            _make_stage2b_md(),
            _make_stage2b_py(body),
            feature_name="demo_feat",
            existing_talib_cols=talib_cols,
        )
        assert not r.ok and r.failed_gate == "gate_2"
        assert needle in (r.reason or "").lower(), f"expected {needle!r} in {r.reason!r}"


def test_build_two_symbols_boundaries_catalog_and_tz(tmp_path: Path) -> None:
    import re

    import pyarrow.compute as pc
    import yaml

    from data_layer.build import run_build
    from data_layer.duckdb_util import open_duckdb
    from data_layer.talib_registry import all_column_names
    from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "two_sym")
    syms = ("EUR_USD", "GBP_USD")
    pre = make_raw_1m(symbols=syms, start="2020-06-28 00:00:00", n_minutes=4 * 24 * 60, seed=11)
    edge_2024 = make_raw_1m(symbols=syms, start="2024-12-31 23:00:00", n_minutes=60, seed=12)
    post_2025 = make_raw_1m(symbols=syms, start=f"{BLIND_START} 00:00:00", n_minutes=120, seed=13)
    _write_table(pre, cfg.paths.raw_parquet_dir / "s_2020.parquet")
    _write_table(edge_2024, cfg.paths.raw_parquet_dir / "s_2024.parquet")
    _write_table(post_2025, cfg.paths.raw_parquet_dir / "s_2025.parquet")

    res, code = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code == 0 and res.status == "ok" and res.build_id is not None
    assert re.fullmatch(r"[0-9a-f]{12}", res.build_id)

    t5 = pq.read_table(cfg.paths.wide_parquet_dir / "features_5m.parquet")
    t1 = pq.read_table(cfg.paths.wide_parquet_dir / "features_1h.parquet")
    assert sorted(set(t5.column("symbol").to_pylist())) == ["EUR_USD", "GBP_USD"]
    assert sorted(set(t1.column("symbol").to_pylist())) == ["EUR_USD", "GBP_USD"]
    h1_vals: dict[str, float] = {}
    for sym in syms:
        sym_rows = t5.filter(pc.equal(t5["symbol"], sym))
        ts_list = sym_rows.column("ts").to_pylist()
        assert ts_list == sorted(ts_list) and len(ts_list) == len(set(ts_list))
        h1_rows = t1.filter(pc.equal(t1["symbol"], sym))
        h1_map = dict(zip(h1_rows.column("ts").to_pylist(), h1_rows.column("rsi_12").to_pylist(), strict=True))
        m5_map = dict(zip(ts_list, sym_rows.column("rsi_12_1h").to_pylist(), strict=True))
        v_prev = m5_map[datetime(2020, 6, 29, 0, 50)]
        v_curr = m5_map[datetime(2020, 6, 29, 0, 55)]
        assert v_prev is not None and v_prev == h1_map[datetime(2020, 6, 28, 23, 0)]
        assert v_curr is not None and v_curr == h1_map[datetime(2020, 6, 29, 0, 0)]
        h1_vals[sym] = v_curr
    assert h1_vals["EUR_USD"] != h1_vals["GBP_USD"]

    with open_duckdb(cfg.paths.duckdb_dir / "train.duckdb", read_only=True) as con:
        r_max = con.execute("SELECT MAX(ts) FROM features_5m").fetchone()
        assert r_max is not None and r_max[0] == datetime(2024, 12, 31, 23, 55)
        r_h1_min = con.execute("SELECT MIN(ts) FROM features_1h").fetchone()
        r_h1_max = con.execute("SELECT MAX(ts) FROM features_1h").fetchone()
        assert r_h1_min is not None and r_h1_min[0] == datetime.fromisoformat(TRAIN_START)
        assert r_h1_max is not None and r_h1_max[0] == datetime(2024, 12, 31, 23, 0)
        t_m5_cols = [r[0] for r in con.execute("DESCRIBE features_5m").fetchall()]
        t_h1_cols = [r[0] for r in con.execute("DESCRIBE features_1h").fetchall()]
        assert not any(c.endswith("_1h") for c in t_h1_cols)

    # Synthetic blind.duckdb metadata check only (column sets match train)
    with open_duckdb(cfg.paths.duckdb_dir / "blind.duckdb", read_only=True) as con_b:
        assert [r[0] for r in con_b.execute("DESCRIBE features_5m").fetchall()] == t_m5_cols
        assert [r[0] for r in con_b.execute("DESCRIBE features_1h").fetchall()] == t_h1_cols
        assert [r[0] for r in con_b.execute("DESCRIBE build_meta").fetchall()] == ["build_id"]

    env = os.environ.copy()
    env["TZ"] = "Australia/Sydney"
    code_tz = (
        "from data_layer.duckdb_util import open_duckdb; "
        f"con = open_duckdb({str(cfg.paths.duckdb_dir / 'train.duckdb')!r}, read_only=True); "
        "lo = con.execute('SELECT MIN(ts) FROM features_5m').fetchone()[0].isoformat(); "
        "hi = con.execute('SELECT MAX(ts) FROM features_5m').fetchone()[0].isoformat(); "
        "con.close(); "
        "print(lo + '|' + hi)"
    )
    proc_tz = subprocess.run([sys.executable, "-c", code_tz], env=env, capture_output=True, text=True, check=True)
    assert proc_tz.stdout.strip() == f"{TRAIN_START}T00:00:00|2024-12-31T23:55:00"

    cat = yaml.safe_load((ws / "catalog.yaml").read_text(encoding="utf-8"))
    assert cat["build_id"] == res.build_id
    assert cat["git_tree"] == "a" * 40
    assert isinstance(cat["talib_version"], str) and "(C " in cat["talib_version"]
    assert re.fullmatch(r"[0-9a-f]{64}", cat["raw_fingerprint_sha256"])
    assert cat["requirements_lock_sha256"] == file_digest(lock)
    assert cat["symbols"] == ["EUR_USD", "GBP_USD"]
    assert cat["timeframes"] == ["5m", "1h"]
    assert cat["periods"] == list(PERIODS)
    assert cat["base_columns"] == list(BASE_NUMERIC_COLUMNS)
    assert set(cat["talib"].keys()) == set(all_column_names())
    forbidden_fields = {"equity", "margin", "leverage", "cash_pnl", "commission", "financing"}
    assert set(cat.keys()) & forbidden_fields == set()


def test_build_step4_symlinks_and_early_failures(tmp_path: Path) -> None:
    from data_layer.build import run_build

    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "s4")
    _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=300),
        cfg.paths.raw_parquet_dir / "eur.parquet",
    )
    res_ok, code_ok = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code_ok == 0 and res_ok.status == "ok"

    train_db = cfg.paths.duckdb_dir / "train.duckdb"
    blind_db = cfg.paths.duckdb_dir / "blind.duckdb"
    catalog_path = ws / "catalog.yaml"
    bid_path = cfg.paths.wide_parquet_dir / "BUILD_ID"

    # catalog.yaml symlink: fail fast BEFORE deleting train.duckdb or BUILD_ID
    cat_target = tmp_path / "cat_target.yaml"
    cat_target.write_text("x: 1\n", encoding="utf-8")
    catalog_path.unlink()
    catalog_path.symlink_to(cat_target)
    res_csym, code_csym = run_build(cfg, workspace_root=ws, git_hash="b" * 40, requirements_lock_path=lock)
    assert code_csym == 2 and res_csym.status == "error"
    assert "symlink" in (res_csym.reason or "").lower()
    assert train_db.exists() and bid_path.exists()
    catalog_path.unlink()

    # catalog.yaml directory causing unlink OSError: BUILD_ID MUST be deleted first
    catalog_path.mkdir()
    res_cdir, code_cdir = run_build(cfg, workspace_root=ws, git_hash="c" * 40, requirements_lock_path=lock)
    assert code_cdir == 2 and res_cdir.status == "error"
    assert not bid_path.exists(), "BUILD_ID must be gone when Step 4 unlink fails"
    catalog_path.rmdir()

    # blind.duckdb dangling symlink rejected (not silently skipped)
    blind_db.unlink()
    blind_db.symlink_to(tmp_path / "nonexistent_blind.duckdb")
    res_bsym, code_bsym = run_build(cfg, workspace_root=ws, git_hash="d" * 40, requirements_lock_path=lock)
    assert code_bsym == 2 and res_bsym.status == "error"
    assert "symlink" in (res_bsym.reason or "").lower()
    assert not bid_path.exists()

    # Early failures on fresh dir leave BUILD_ID absent (raw_validate & custom Gate 1)
    _, cfg_e, ws_e, lock_e = _make_stage2b_config(tmp_path / "early")
    bad_raw = _mutate_col(
        make_raw_1m(symbols=("EUR_USD",), start=f"{BLIND_START} 00:00:00", n_minutes=5),
        "bid_open",
        [-55.5, 1.1, 1.1, 1.1, 1.1],
    )
    _write_table(bad_raw, cfg_e.paths.raw_parquet_dir / "bad.parquet")
    res_rv, code_rv = run_build(cfg_e, workspace_root=ws_e, git_hash="e" * 40, requirements_lock_path=lock_e)
    assert code_rv == 1 and res_rv.stage == "raw_validate"
    assert "-55.5" not in (res_rv.reason or "") and BLIND_START not in (res_rv.reason or "")
    assert not (cfg_e.paths.wide_parquet_dir / "BUILD_ID").exists()

    (cfg_e.paths.raw_parquet_dir / "bad.parquet").unlink()
    _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=60),
        cfg_e.paths.raw_parquet_dir / "good.parquet",
    )
    (ws_e / "custom_features" / "bad_g1.md").write_text(
        _make_stage2b_md(name="bad_g1", periods=[], depends_on=["mid_close"], warmup_bars=0),
        encoding="utf-8",
    )
    (ws_e / "custom_features" / "bad_g1.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'bad_g1': df['mid_close'].cumsum()}, index=df.index)",
            name="bad_g1",
            periods=[],
            depends_on=["mid_close"],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    res_g1, code_g1 = run_build(cfg_e, workspace_root=ws_e, git_hash="f" * 40, requirements_lock_path=lock_e)
    assert code_g1 == 1 and res_g1.stage == "features" and "gate_1" in (res_g1.reason or "")
    assert not (cfg_e.paths.wide_parquet_dir / "BUILD_ID").exists()


def test_features_custom_contract_rejections_and_input_copy(tmp_path: Path) -> None:
    from data_layer.features import FeatureError, build_features
    from data_layer.gates import validate_custom_features_dir
    from data_layer.talib_registry import all_column_names

    raw_p = _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-28 00:00:00", n_minutes=120),
        tmp_path / "eur.parquet",
    )
    talib_cols = frozenset(all_column_names())
    bad_bodies = [
        ("bool_out", "    return pd.DataFrame({'c_bad': df['mid_close'] > 0.0}, index=df.index)", "bool"),
        (
            "f32_out",
            "    return pd.DataFrame({'c_bad': df['mid_close'].to_numpy().astype(np.float32)}, index=df.index)",
            "float64",
        ),
        ("wrong_col", "    return pd.DataFrame({'other': df['mid_close']}, index=df.index)", "columns"),
        (
            "bad_idx",
            "    return pd.DataFrame({'c_bad': df['mid_close'].to_numpy()}, index=range(1, len(df) + 1))",
            "index",
        ),
        ("not_df", "    return df['mid_close']", "DataFrame"),
    ]
    for label, body, needle in bad_bodies:
        cdir = tmp_path / f"c_{label}"
        cdir.mkdir()
        (cdir / "c_bad.md").write_text(
            _make_stage2b_md(name="c_bad", periods=[], depends_on=["mid_close"], warmup_bars=0),
            encoding="utf-8",
        )
        (cdir / "c_bad.py").write_text(
            _make_stage2b_py(body, name="c_bad", periods=[], depends_on=["mid_close"], warmup_bars=0),
            encoding="utf-8",
        )
        specs = validate_custom_features_dir(cdir, existing_talib_cols=talib_cols)
        with pytest.raises(FeatureError, match=needle):
            build_features([raw_p], ["EUR_USD"], wide_parquet_dir=tmp_path / f"w_{label}", custom_features=specs)

    cdir_mut = tmp_path / "c_mut"
    cdir_mut.mkdir()
    (cdir_mut / "c_mut.md").write_text(
        _make_stage2b_md(name="c_mut", periods=[], depends_on=["mid_close"], warmup_bars=0),
        encoding="utf-8",
    )
    (cdir_mut / "c_mut.py").write_text(
        _make_stage2b_py(
            "    orig = df['mid_close'].to_numpy().copy()\n"
            "    df.loc[:, 'mid_close'] = 999.0\n"
            "    return pd.DataFrame({'c_mut': orig}, index=df.index)",
            name="c_mut",
            periods=[],
            depends_on=["mid_close"],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    specs_mut = validate_custom_features_dir(cdir_mut, existing_talib_cols=talib_cols)
    res_mut = build_features([raw_p], ["EUR_USD"], wide_parquet_dir=tmp_path / "w_mut", custom_features=specs_mut)
    t5 = pq.read_table(res_mut.features_5m_path)
    assert t5.column("mid_close").to_pylist() == t5.column("c_mut").to_pylist()
    assert all(v != 999.0 for v in t5.column("mid_close").to_pylist())


# =============================================================================
# Stage 2c: Gate 3/4 sandbox, check-feature CLI, INV-L1, Branch A, L1-8..L1-12
# =============================================================================


def _stage2c_write_draft(
    ws_dir: Path,
    name: str,
    py_body: str,
    *,
    timeframe: str = "5m",
    periods: list[int] | None = None,
    depends_on: list[str] | None = None,
    outputs: list[str] | None = None,
    warmup_bars: int = 24,
    imports: str = "import numpy as np\nimport pandas as pd\n",
    note: str = "zero denom returns 0.0",
) -> tuple[Path, Path]:
    drafts = ws_dir / "_drafts"
    drafts.mkdir(parents=True, exist_ok=True)
    md_p = drafts / f"{name}.md"
    py_p = drafts / f"{name}.py"
    md_p.write_text(
        _make_stage2b_md(
            name=name,
            timeframe=timeframe,
            periods=periods,
            depends_on=depends_on,
            outputs=outputs,
            warmup_bars=warmup_bars,
            note=note,
        ),
        encoding="utf-8",
    )
    py_p.write_text(
        _make_stage2b_py(
            py_body,
            name=name,
            timeframe=timeframe,
            periods=periods,
            depends_on=depends_on,
            outputs=outputs,
            warmup_bars=warmup_bars,
            imports=imports,
        ),
        encoding="utf-8",
    )
    return md_p, py_p


def _stage2c_build_fixture(
    tmp_path: Path,
    *,
    symbols: tuple[str, ...] = ("AUD_USD", "USD_JPY"),
    start: str = "2020-06-20 00:00:00",
    n_minutes: int = 22 * 24 * 60,
    extra_2025: bool = True,
) -> tuple[Path, Config, Path, Path]:
    """Build a synthetic 2-symbol dataset (~288 1h train bars, ~3,456 5m train bars)."""
    from data_layer.build import run_build

    cfg_path, cfg, ws, lock = _make_stage2b_config(tmp_path)
    (ws / "_drafts").mkdir(parents=True, exist_ok=True)
    for idx, sym in enumerate(symbols):
        tbl = make_raw_1m(
            symbols=(sym,),
            start=start,
            n_minutes=n_minutes,
            base_price=1.1 + 0.5 * idx,
            seed=20260 + idx,
        )
        _write_table(tbl, cfg.paths.raw_parquet_dir / f"{sym.lower()}_2020.parquet")
        if extra_2025:
            t25 = make_raw_1m(
                symbols=(sym,),
                start=f"{BLIND_START} 00:00:00",
                n_minutes=120,
                base_price=1.1 + 0.5 * idx,
                seed=20265 + idx,
            )
            _write_table(t25, cfg.paths.raw_parquet_dir / f"{sym.lower()}_2025.parquet")
    res, code = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code == 0 and res.status == "ok" and res.build_id is not None
    return cfg_path, cfg, ws, lock


class _Stage2cPositiveSpec(NamedTuple):
    name: str
    timeframe: str
    periods: tuple[int, ...]
    depends_on: tuple[str, ...]
    outputs: tuple[str, ...]
    warmup_bars: int
    imports: str
    body: str


_STAGE2C_EIGHT_POSITIVES: tuple[_Stage2cPositiveSpec, ...] = (
    _Stage2cPositiveSpec(
        name="zscore_close_24",
        timeframe="5m",
        periods=(24,),
        depends_on=("mid_close",),
        outputs=("zscore_close_24",),
        warmup_bars=24,
        imports="import numpy as np\nimport pandas as pd\n",
        body=(
            "    s = df['mid_close']\n"
            "    mu = s.rolling(24, min_periods=24).mean()\n"
            "    sd = s.rolling(24, min_periods=24).std()\n"
            "    z = (s - mu) / sd.replace(0.0, np.nan)\n"
            "    out = z.to_numpy(dtype=np.float64).copy()\n"
            "    mask = mu.notna().to_numpy() & sd.notna().to_numpy()\n"
            "    out[mask & np.isnan(out)] = 0.0\n"
            "    return pd.DataFrame({'zscore_close_24': out}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="ewm_spread_24",
        timeframe="5m",
        periods=(24,),
        depends_on=("mid_close",),
        outputs=("ewm_spread_24",),
        warmup_bars=24,
        imports="import numpy as np\nimport pandas as pd\n",
        body=(
            "    s = df['mid_close']\n"
            "    e = s.ewm(span=24, adjust=False, min_periods=24).mean()\n"
            "    out = (s - e).to_numpy(dtype=np.float64).copy()\n"
            "    return pd.DataFrame({'ewm_spread_24': out}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="rsi12_lag1",
        timeframe="5m",
        periods=(12,),
        depends_on=("mid_close",),
        outputs=("rsi12_lag1",),
        warmup_bars=13,
        imports="import numpy as np\nimport pandas as pd\nimport talib\n",
        body=(
            "    c = np.ascontiguousarray(df['mid_close'].to_numpy(dtype=np.float64))\n"
            "    r = pd.Series(talib.RSI(c, timeperiod=12), index=df.index).shift(1)\n"
            "    return pd.DataFrame({'rsi12_lag1': r.to_numpy(dtype=np.float64)}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="multi_out_bb_pos",
        timeframe="5m",
        periods=(24,),
        depends_on=("mid_close",),
        outputs=("bb_width_24", "bb_pos_24"),
        warmup_bars=24,
        imports="import numpy as np\nimport pandas as pd\nimport talib\n",
        body=(
            "    c = np.ascontiguousarray(df['mid_close'].to_numpy(dtype=np.float64))\n"
            "    up, mid, lo = talib.BBANDS(c, timeperiod=24)\n"
            "    width = up - lo\n"
            "    valid = np.isfinite(up) & np.isfinite(mid) & np.isfinite(lo)\n"
            "    pos = np.full(len(df), np.nan, dtype=np.float64)\n"
            "    nz = valid & (width > 0.0)\n"
            "    pos[nz] = (c[nz] - lo[nz]) / width[nz]\n"
            "    pos[valid & (width == 0.0)] = 0.0\n"
            "    return pd.DataFrame({'bb_width_24': width, 'bb_pos_24': pos}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="h1_mom_diff",
        timeframe="1h",
        periods=(6,),
        depends_on=("mid_close",),
        outputs=("h1_mom_diff",),
        warmup_bars=6,
        imports="import numpy as np\nimport pandas as pd\n",
        body=(
            "    d = df['mid_close'].diff(6).to_numpy(dtype=np.float64).copy()\n"
            "    return pd.DataFrame({'h1_mom_diff': d}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="full_nan_copy_24",
        timeframe="5m",
        periods=(24,),
        depends_on=("mid_close",),
        outputs=("full_nan_copy_24",),
        warmup_bars=24,
        imports="import numpy as np\nimport pandas as pd\n",
        body=(
            "    c = df['mid_close'].to_numpy(dtype=np.float64).copy()\n"
            "    out = np.full(len(df), np.nan, dtype=np.float64)\n"
            "    sma = df['mid_close'].rolling(24, min_periods=24).mean().to_numpy(dtype=np.float64).copy()\n"
            "    ok = np.isfinite(sma)\n"
            "    out[ok] = c[ok] - sma[ok]\n"
            "    return pd.DataFrame({'full_nan_copy_24': out}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="local_helper_range",
        timeframe="5m",
        periods=(24,),
        depends_on=("mid_high", "mid_low"),
        outputs=("local_helper_range",),
        warmup_bars=24,
        imports="import numpy as np\nimport pandas as pd\n",
        body=(
            "    def _span(hi, lo):\n"
            "        return hi - lo\n"
            "    raw_sp = _span(df['mid_high'], df['mid_low'])\n"
            "    avg_sp = raw_sp.rolling(24, min_periods=24).mean()\n"
            "    out = avg_sp.to_numpy(dtype=np.float64).copy()\n"
            "    return pd.DataFrame({'local_helper_range': out}, index=df.index)"
        ),
    ),
    _Stage2cPositiveSpec(
        name="macd_kw_12_24_12",
        timeframe="5m",
        periods=(12, 24),
        depends_on=("mid_close",),
        outputs=("macd_kw_12_24_12",),
        warmup_bars=35,
        imports="import numpy as np\nimport pandas as pd\nimport talib\n",
        body=(
            "    c = np.ascontiguousarray(df['mid_close'].to_numpy(dtype=np.float64))\n"
            "    m, _s, _h = talib.MACD(c, fastperiod=12, slowperiod=24, signalperiod=12)\n"
            "    out = np.ascontiguousarray(m, dtype=np.float64)\n"
            "    return pd.DataFrame({'macd_kw_12_24_12': out}, index=df.index)"
        ),
    ),
)


def test_stage2c_eight_positives_pass_and_move(tmp_path: Path) -> None:
    from data_layer.gates import check_feature

    _, cfg, ws, _ = _stage2c_build_fixture(tmp_path)
    for spec in _STAGE2C_EIGHT_POSITIVES:
        d_md, d_py = _stage2c_write_draft(
            ws,
            spec.name,
            spec.body,
            timeframe=spec.timeframe,
            periods=list(spec.periods),
            depends_on=list(spec.depends_on),
            outputs=list(spec.outputs),
            warmup_bars=spec.warmup_bars,
            imports=spec.imports,
        )
        res, code = check_feature(spec.name, cfg=cfg, workspace_root=ws)
        payload = json.loads(json.dumps(res.to_dict(), allow_nan=False))
        assert set(payload.keys()) == {"status", "feature", "failed_gate", "reason"}
        assert code == 0, f"{spec.name} failed: {payload}"
        assert payload["status"] == "pass" and payload["feature"] == spec.name
        assert payload["failed_gate"] is None and payload["reason"] is None
        assert not d_md.exists() and not d_py.exists()
        assert (ws / "custom_features" / f"{spec.name}.md").is_file()
        assert (ws / "custom_features" / f"{spec.name}.py").is_file()

    # Duplicate name already in custom_features -> exit 2, draft stays untouched
    dup_md, dup_py = _stage2c_write_draft(
        ws,
        "zscore_close_24",
        _STAGE2C_EIGHT_POSITIVES[0].body,
        periods=[24],
        depends_on=["mid_close"],
        outputs=["zscore_close_24"],
        warmup_bars=24,
    )
    res_dup, code_dup = check_feature("zscore_close_24", cfg=cfg, workspace_root=ws)
    assert code_dup == 2 and res_dup.status == "fail"
    assert dup_md.exists() and dup_py.exists()


def test_stage2c_key_negatives_and_cow_trap(tmp_path: Path) -> None:
    from data_layer.gates import check_feature

    _, cfg, ws, _ = _stage2c_build_fixture(tmp_path)

    neg_cases: list[tuple[str, str, int, str, int, str]] = [
        # (name, timeframe, warmup_bars, expected_gate, expected_exit, body)
        (
            "neg_const_col",
            "5m",
            6,
            "gate_3",
            1,
            "    out = np.full(len(df), 1.0, dtype=np.float64)\n"
            "    return pd.DataFrame({'neg_const_col': out}, index=df.index)",
        ),
        (
            "neg_bool_out",
            "5m",
            6,
            "gate_3",
            1,
            "    return pd.DataFrame({'neg_bool_out': df['mid_close'] > 0.0}, index=df.index)",
        ),
        (
            "neg_nan_after_wu",
            "5m",
            6,
            "gate_3",
            1,
            "    out = df['mid_close'].to_numpy(dtype=np.float64).copy()\n"
            "    out[-1] = np.nan\n"
            "    return pd.DataFrame({'neg_nan_after_wu': out}, index=df.index)",
        ),
        (
            "neg_inf_out",
            "5m",
            6,
            "gate_3",
            1,
            "    out = df['mid_close'].to_numpy(dtype=np.float64).copy()\n"
            "    out[-1] = np.inf\n"
            "    return pd.DataFrame({'neg_inf_out': out}, index=df.index)",
        ),
        (
            "neg_lookahead_z",
            "5m",
            24,
            "gate_4",
            1,
            "    s = df['mid_close']\n"
            "    z = (s - s.mean()) / s.std()\n"
            "    return pd.DataFrame({'neg_lookahead_z': z.to_numpy(dtype=np.float64)}, index=df.index)",
        ),
        (
            "neg_blind_comment",
            "5m",
            6,
            "gate_1",
            1,
            "    # do not reference blind_spot\n"
            "    return pd.DataFrame({'neg_blind_comment': df['mid_close']}, index=df.index)",
        ),
        (
            "neg_resample_last",
            "5m",
            6,
            "gate_1",
            1,
            "    return pd.DataFrame({'neg_resample_last': df.resample('1h').last()['mid_close']}, index=df.index)",
        ),
        (
            "neg_cow_trap",
            "5m",
            6,
            "gate_3",
            1,
            "    out = pd.DataFrame({'neg_cow_trap': np.full(len(df), np.nan, dtype=np.float64)}, index=df.index)\n"
            "    out['neg_cow_trap'].iloc[6:] = df['mid_close'].iloc[6:].to_numpy(dtype=np.float64)\n"
            "    return out",
        ),
    ]
    for name, tf, wu, exp_gate, exp_exit, body in neg_cases:
        d_md, d_py = _stage2c_write_draft(ws, name, body, timeframe=tf, periods=[], warmup_bars=wu)
        res, code = check_feature(name, cfg=cfg, workspace_root=ws)
        assert code == exp_exit, f"{name}: expected exit {exp_exit}, got {code} ({res})"
        assert res.status == "fail" and res.failed_gate == exp_gate, f"{name}: got {res}"
        # Failures must NEVER move files into custom_features/
        assert d_md.exists() and d_py.exists()
        assert not (ws / "custom_features" / f"{name}.py").exists()

    # 1h feature selects features_1h (only ~288 1h bars vs ~3456 5m bars -> warmup=100 fails insufficient_sample)
    d1_md, d1_py = _stage2c_write_draft(
        ws,
        "h1_too_long_wu",
        "    return pd.DataFrame({'h1_too_long_wu': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
        timeframe="1h",
        periods=[],
        warmup_bars=100,
    )
    res_h1, code_h1 = check_feature("h1_too_long_wu", cfg=cfg, workspace_root=ws)
    assert code_h1 == 2 and res_h1.failed_gate == "insufficient_sample"
    assert d1_md.exists() and d1_py.exists()

    # Bad names (0x1f / on) -> exit 2
    for bad_name in ("0x1f", "on", "../evil"):
        res_bn, code_bn = check_feature(bad_name, cfg=cfg, workspace_root=ws)
        assert code_bn == 2 and res_bn.status == "fail"

    # Symlink in _drafts/ -> exit 2
    ext_py = tmp_path / "ext_sym.py"
    ext_py.write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'sym_feat': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
            name="sym_feat",
            periods=[],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    (ws / "_drafts" / "sym_feat.md").write_text(
        _make_stage2b_md(name="sym_feat", periods=[], warmup_bars=0), encoding="utf-8"
    )
    (ws / "_drafts" / "sym_feat.py").symlink_to(ext_py)
    res_sym, code_sym = check_feature("sym_feat", cfg=cfg, workspace_root=ws)
    assert code_sym == 2 and res_sym.status == "fail" and "symlink" in (res_sym.reason or "").lower()

    # Output collision with existing custom feature -> gate_2 exit 1
    _stage2c_write_draft(
        ws,
        "owner_feat",
        "    return pd.DataFrame({'shared_col': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
        periods=[],
        outputs=["shared_col"],
        warmup_bars=0,
    )
    r_own, c_own = check_feature("owner_feat", cfg=cfg, workspace_root=ws)
    assert c_own == 0 and r_own.status == "pass"

    _stage2c_write_draft(
        ws,
        "clash_feat",
        "    return pd.DataFrame({'shared_col': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
        periods=[],
        outputs=["shared_col"],
        warmup_bars=0,
    )
    r_cl, c_cl = check_feature("clash_feat", cfg=cfg, workspace_root=ws)
    assert c_cl == 1 and r_cl.failed_gate == "gate_2" and "collides" in (r_cl.reason or "").lower()

    # Child print() noise must NOT corrupt temp-file JSON result
    _stage2c_write_draft(
        ws,
        "noisy_print_feat",
        "    print('NOT_JSON_GARBAGE', '{bad')\n"
        "    return pd.DataFrame({'noisy_print_feat': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
        periods=[],
        warmup_bars=0,
    )
    r_np, c_np = check_feature("noisy_print_feat", cfg=cfg, workspace_root=ws)
    assert c_np == 0 and r_np.status == "pass"


def test_stage2c_insufficient_sample_warmup720_n740(tmp_path: Path) -> None:
    from data_layer.gates import check_feature

    # 740 5m bars = 3700 minutes starting at TRAIN_START
    _, cfg, ws, _ = _stage2c_build_fixture(
        tmp_path,
        symbols=("AUD_USD",),
        start=f"{TRAIN_START} 00:00:00",
        n_minutes=740 * 5,
        extra_2025=False,
    )
    _stage2c_write_draft(
        ws,
        "wu720_short",
        "    return pd.DataFrame({'wu720_short': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
        periods=[],
        warmup_bars=720,
    )
    res, code = check_feature("wu720_short", cfg=cfg, workspace_root=ws)
    assert code == 2 and res.status == "fail" and res.failed_gate == "insufficient_sample"


def test_stage2c_dual_symbol_sampling_picks_first_and_most_bars(tmp_path: Path) -> None:
    from data_layer.build import run_build
    from data_layer.gates import run_gate3_gate4_sandbox

    _, cfg, ws, lock = _make_stage2b_config(tmp_path)
    # AAA_USD: 100 5m bars (alpha first)
    # MMM_USD: 120 5m bars (middle, must NOT be picked)
    # ZZZ_USD: 200 5m bars (most valid train bars)
    for idx, (sym, n5) in enumerate([("AAA_USD", 100), ("MMM_USD", 120), ("ZZZ_USD", 200)]):
        t = make_raw_1m(
            symbols=(sym,),
            start=f"{TRAIN_START} 00:00:00",
            n_minutes=n5 * 5,
            base_price=1.0 + idx,
            seed=50 + idx,
        )
        _write_table(t, cfg.paths.raw_parquet_dir / f"{sym}.parquet")
    res_b, code_b = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code_b == 0 and res_b.status == "ok"

    _, py_p = _stage2c_write_draft(
        ws,
        "dual_sym_ok",
        "    return pd.DataFrame({'dual_sym_ok': df['mid_close'].to_numpy(dtype=np.float64)}, index=df.index)",
        periods=[],
        warmup_bars=10,
    )
    sb = run_gate3_gate4_sandbox(
        py_path=py_p,
        duckdb_dir=cfg.paths.duckdb_dir,
        timeframe="5m",
        depends_on=("mid_close",),
        outputs=("dual_sym_ok",),
        warmup_bars=10,
    )
    assert sb.ok, f"sandbox failed: {sb}"
    assert [s.symbol for s in sb.samples] == ["AAA_USD", "ZZZ_USD"]
    assert [s.rows for s in sb.samples] == [100, 200]
    assert sb.vm_peak_kb is not None and sb.vm_peak_kb > 0
    assert sb.ru_maxrss_kb is not None and sb.ru_maxrss_kb > 0


def test_stage2c_gate4_cut_le_warmup_still_checks_mask_and_delta(tmp_path: Path) -> None:
    from data_layer.gates import check_feature

    _, cfg, ws, _ = _stage2c_build_fixture(
        tmp_path,
        symbols=("AUD_USD",),
        start=f"{TRAIN_START} 00:00:00",
        n_minutes=200 * 5,
        extra_2025=False,
    )
    # With n=200, warmup=40: cuts are [20, 60, 120, 180].
    # Leak future value ONLY at index 10 (< cut=20 <= warmup=40) via index 150 -> caught at cut=20!
    _stage2c_write_draft(
        ws,
        "leak_before_warmup",
        "    out = df['mid_close'].to_numpy(dtype=np.float64).copy()\n"
        "    out[10] = out[150]\n"
        "    return pd.DataFrame({'leak_before_warmup': out}, index=df.index)",
        periods=[],
        warmup_bars=40,
    )
    res, code = check_feature("leak_before_warmup", cfg=cfg, workspace_root=ws)
    assert code == 1 and res.failed_gate == "gate_4"
    assert "cut=20" in (res.reason or ""), f"expected cut=20 failure, got: {res.reason!r}"


def test_stage2c_inv_l1_branch_a_and_build_id_strict_regex(tmp_path: Path) -> None:
    import re

    import yaml

    from data_layer.build import run_build
    from data_layer.duckdb_util import open_duckdb
    from data_layer.talib_registry import all_column_names
    from data_layer.validate_raw import BASE_NUMERIC_COLUMNS

    _, cfg, ws, lock = _stage2c_build_fixture(tmp_path)
    bid_path = cfg.paths.wide_parquet_dir / "BUILD_ID"
    blind_db = cfg.paths.duckdb_dir / "blind.duckdb"
    train_db = cfg.paths.duckdb_dir / "train.duckdb"

    old_bid = bid_path.read_text(encoding="utf-8")
    assert re.fullmatch(r"[0-9a-f]{12}", old_bid)
    blind_stat_before = blind_db.stat()

    old_t5 = pq.read_table(cfg.paths.wide_parquet_dir / "features_5m.parquet")
    old_t1 = pq.read_table(cfg.paths.wide_parquet_dir / "features_1h.parquet")
    with open_duckdb(blind_db, read_only=True) as con_b:
        old_b5_cols = [r[0] for r in con_b.execute("DESCRIBE features_5m").fetchall()]
        old_b1_cols = [r[0] for r in con_b.execute("DESCRIBE features_1h").fetchall()]

    # Add 1 custom 5m + 1 custom 1h feature directly into custom_features/ (simulate promoted features)
    for name, tf, wu, body in [
        (
            "inv_m5",
            "5m",
            12,
            "    return pd.DataFrame({'inv_m5': df['mid_close'].rolling(12).mean()}, index=df.index)",
        ),
        (
            "inv_h1",
            "1h",
            6,
            "    return pd.DataFrame({'inv_h1': df['mid_close'].rolling(6).mean()}, index=df.index)",
        ),
    ]:
        (ws / "custom_features" / f"{name}.md").write_text(
            _make_stage2b_md(name=name, timeframe=tf, periods=[wu], warmup_bars=wu), encoding="utf-8"
        )
        (ws / "custom_features" / f"{name}.py").write_text(
            _make_stage2b_py(body, name=name, timeframe=tf, periods=[wu], warmup_bars=wu), encoding="utf-8"
        )

    res2, code2 = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code2 == 0 and res2.status == "ok" and res2.build_id is not None
    new_bid = bid_path.read_text(encoding="utf-8")
    assert new_bid == res2.build_id
    assert re.fullmatch(r"[0-9a-f]{12}", new_bid)
    assert new_bid != old_bid

    # blind.duckdb inode & mtime strictly unchanged (Branch A)
    blind_stat_after = blind_db.stat()
    assert blind_stat_after.st_ino == blind_stat_before.st_ino
    assert blind_stat_after.st_mtime_ns == blind_stat_before.st_mtime_ns

    # INV-L1: every old column bit-equal on both features_5m & features_1h
    new_t5 = pq.read_table(cfg.paths.wide_parquet_dir / "features_5m.parquet")
    new_t1 = pq.read_table(cfg.paths.wide_parquet_dir / "features_1h.parquet")
    assert new_t5.num_rows == old_t5.num_rows and new_t5.num_rows > 0
    assert new_t1.num_rows == old_t1.num_rows and new_t1.num_rows > 0
    assert old_t5.column("rsi_12").null_count > 0
    assert "inv_m5" in new_t5.column_names and "inv_h1_1h" in new_t5.column_names
    assert "inv_h1" in new_t1.column_names and "inv_h1_1h" not in new_t1.column_names
    for old_t, new_t in ((old_t5, new_t5), (old_t1, new_t1)):
        for col in old_t.column_names:
            c_old = old_t.column(col).combine_chunks()
            c_new = new_t.column(col).combine_chunks()
            if pa.types.is_float64(c_old.type):
                assert c_old.is_null().equals(c_new.is_null()), f"null mask mismatch in {col}"
                a = c_old.to_numpy(zero_copy_only=False)
                b = c_new.to_numpy(zero_copy_only=False)
                assert np.array_equal(a.view(np.uint64), b.view(np.uint64)), f"bit mismatch in {col}"
            else:
                assert c_old.equals(c_new), f"mismatch in {col}"

    # Metadata column sets match between train & blind (NO blind data rows queried)
    with open_duckdb(train_db, read_only=True) as con_t:
        t5_cols = [r[0] for r in con_t.execute("DESCRIBE features_5m").fetchall()]
        t1_cols = [r[0] for r in con_t.execute("DESCRIBE features_1h").fetchall()]
    with open_duckdb(blind_db, read_only=True) as con_b:
        b5_cols = [r[0] for r in con_b.execute("DESCRIBE features_5m").fetchall()]
        b1_cols = [r[0] for r in con_b.execute("DESCRIBE features_1h").fetchall()]
    assert b5_cols == t5_cols and b1_cols == t1_cols
    assert len(b5_cols) == len(old_b5_cols) + 2
    assert len(b1_cols) == len(old_b1_cols) + 1

    # catalog.yaml exact schema
    cat = yaml.safe_load((ws / "catalog.yaml").read_text(encoding="utf-8"))
    assert cat["build_id"] == new_bid
    assert cat["base_columns"] == list(BASE_NUMERIC_COLUMNS)
    assert set(cat["talib"].keys()) == set(all_column_names())
    assert set(cat["custom"].keys()) == {"inv_m5", "inv_h1_1h"}
    assert cat["custom"]["inv_m5"]["tf"] == "5m"
    assert cat["custom"]["inv_h1_1h"]["tf"] == "1h"
    assert {"equity", "margin", "leverage", "cash_pnl", "commission", "financing"}.isdisjoint(cat.keys())

    # L1-8: hot-swapping BUILD_ID reflected immediately by build_meta without rebuilding views
    swapped = "f" * 12
    bid_path.write_text(swapped, encoding="utf-8")
    with open_duckdb(train_db, read_only=True) as con_t:
        assert con_t.execute("SELECT build_id FROM build_meta").fetchall() == [(swapped,)]
    with open_duckdb(blind_db, read_only=True) as con_b:
        assert con_b.execute("SELECT build_id FROM build_meta").fetchall() == [(swapped,)]

    # Missing / empty BUILD_ID -> 0 rows; malformed values fail strict fullmatch (no .strip())
    bid_path.unlink()
    with open_duckdb(train_db, read_only=True) as con_t:
        assert con_t.execute("SELECT build_id FROM build_meta").fetchall() == []
    bid_path.write_text("", encoding="utf-8")
    with open_duckdb(train_db, read_only=True) as con_t:
        assert con_t.execute("SELECT build_id FROM build_meta").fetchall() == []
    for bad_bid in (
        f"{swapped}\n",
        f"{swapped}\t",
        f"{swapped}\r",
        "A" * 12,
        "a" * 13,
        f"{swapped}\n{swapped}",
    ):
        bid_path.write_text(bad_bid, encoding="utf-8")
        with open_duckdb(train_db, read_only=True) as con_t:
            row = con_t.execute("SELECT build_id FROM build_meta").fetchone()
            assert row is not None
            raw_meta = str(row[0])
            assert re.fullmatch(r"[0-9a-f]{12}", raw_meta) is None, f"unexpected match for {bad_bid!r}"


def test_stage2c_build_runs_gate12_only_and_unsampled_inf_location(tmp_path: Path) -> None:
    from data_layer.build import run_build

    # 1. Gate 3-only violation (constant column nunique <= 8) in custom_features/ MUST pass build
    _, cfg_c, ws_c, lock_c = _stage2c_build_fixture(tmp_path / "const_ok", extra_2025=False)
    (ws_c / "custom_features" / "const_g3.md").write_text(
        _make_stage2b_md(name="const_g3", periods=[], warmup_bars=0), encoding="utf-8"
    )
    (ws_c / "custom_features" / "const_g3.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'const_g3': np.full(len(df), 42.0, dtype=np.float64)}, index=df.index)",
            name="const_g3",
            periods=[],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    res_c, code_c = run_build(cfg_c, workspace_root=ws_c, git_hash="a" * 40, requirements_lock_path=lock_c)
    assert code_c == 0 and res_c.status == "ok", f"expected build to succeed with Gate3-only issue: {res_c}"

    # 2. Gate 1 violation in custom_features/ MUST fail build
    (ws_c / "custom_features" / "bad_g1.md").write_text(
        _make_stage2b_md(name="bad_g1", periods=[], warmup_bars=0), encoding="utf-8"
    )
    (ws_c / "custom_features" / "bad_g1.py").write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'bad_g1': df['mid_close'].cumsum()}, index=df.index)",
            name="bad_g1",
            periods=[],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    res_g1, code_g1 = run_build(cfg_c, workspace_root=ws_c, git_hash="b" * 40, requirements_lock_path=lock_c)
    assert code_g1 == 1 and res_g1.status == "error" and "gate_1" in (res_g1.reason or "")

    # 3. Unsampled symbol triggers inf in 2025+ -> build reports feature_name + symbol without 2025+ ts/value
    _, cfg_i, ws_i, lock_i = _stage2c_build_fixture(
        tmp_path / "unsamp_inf",
        symbols=("AAA_USD", "MMM_USD", "ZZZ_USD"),
        start=f"{TRAIN_START} 00:00:00",
        n_minutes=120 * 5,
        extra_2025=False,
    )
    # Add 2025+ data ONLY on MMM_USD (middle symbol, not first/most) with extreme price > 100.0
    t25 = make_raw_1m(
        symbols=("MMM_USD",),
        start=f"{BLIND_START} 00:00:00",
        n_minutes=60,
        base_price=500.0,
        seed=777,
    )
    _write_table(t25, cfg_i.paths.raw_parquet_dir / "mmm_2025.parquet")
    (ws_i / "custom_features" / "inf_on_mmm.md").write_text(
        _make_stage2b_md(name="inf_on_mmm", periods=[], warmup_bars=0), encoding="utf-8"
    )
    (ws_i / "custom_features" / "inf_on_mmm.py").write_text(
        _make_stage2b_py(
            "    arr = df['mid_close'].to_numpy(dtype=np.float64).copy()\n"
            "    arr[arr > 100.0] = np.inf\n"
            "    return pd.DataFrame({'inf_on_mmm': arr}, index=df.index)",
            name="inf_on_mmm",
            periods=[],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    old_bid_i = (cfg_i.paths.wide_parquet_dir / "BUILD_ID").read_text(encoding="utf-8")
    res_inf, code_inf = run_build(cfg_i, workspace_root=ws_i, git_hash="a" * 40, requirements_lock_path=lock_i)
    assert code_inf == 1 and res_inf.status == "error"
    assert (cfg_i.paths.wide_parquet_dir / "BUILD_ID").read_text(encoding="utf-8") == old_bid_i
    assert not (cfg_i.paths.wide_parquet_dir / "features_5m.parquet.tmp").exists()
    assert not (cfg_i.paths.wide_parquet_dir / "features_1h.parquet.tmp").exists()
    msg = res_inf.reason or ""
    assert "inf_on_mmm" in msg and "MMM_USD" in msg
    assert BLIND_START not in msg and "500.0" not in msg


def test_stage2c_cli_check_feature_rejects_workspace_root_and_4_key_json(tmp_path: Path) -> None:
    import shutil

    from data_layer.config import REPO_ROOT

    # Strictly reject --workspace-root, --par-url, --token on CLI
    for args in (
        ["check-feature", "foo", "--workspace-root", str(tmp_path)],
        ["check-feature", "foo", "--par-url", FAKE_NEW_URL],
        ["check-feature", "foo", "--token", "secret"],
    ):
        proc = subprocess.run(
            [sys.executable, "-m", "data_layer.cli", *args],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 2
        assert "objectstorage" not in proc.stderr and "objectstorage" not in proc.stdout

    # Run real CLI check-feature inside a scratch clone + temp 4 dirs
    scratch = tmp_path / "scratch_cli"
    subprocess.run(["git", "clone", str(REPO_ROOT), str(scratch)], check=True, capture_output=True)
    for fname in ("gates.py", "cli.py"):
        shutil.copy2(REPO_ROOT / "data_layer" / fname, scratch / "data_layer" / fname)
    cfg_path, cfg, _, _ = _make_stage2b_config(tmp_path / "cli_cf")
    _write_table(
        make_raw_1m(symbols=("AUD_USD",), start=f"{TRAIN_START} 00:00:00", n_minutes=300 * 5),
        cfg.paths.raw_parquet_dir / "aud.parquet",
    )
    from data_layer.build import run_build

    res_b, code_b = run_build(cfg, workspace_root=scratch / "strategy_search", git_hash="a" * 40,
                              requirements_lock_path=scratch / "requirements.lock")
    assert code_b == 0 and res_b.status == "ok"

    _stage2c_write_draft(
        scratch / "strategy_search",
        "cli_ok_feat",
        "    return pd.DataFrame({'cli_ok_feat': df['mid_close'].rolling(12).mean()}, index=df.index)",
        periods=[12],
        warmup_bars=12,
    )
    env = os.environ.copy()
    env["QUANT_CONFIG"] = str(cfg_path)
    proc_ok = subprocess.run(
        [sys.executable, "-m", "data_layer.cli", "check-feature", "cli_ok_feat"],
        cwd=scratch,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc_ok.returncode == 0, f"stdout={proc_ok.stdout} stderr={proc_ok.stderr}"
    payload = json.loads(proc_ok.stdout, parse_constant=lambda c: (_ for _ in ()).throw(ValueError(c)))
    assert set(payload.keys()) == {"status", "feature", "failed_gate", "reason"}
    assert payload["status"] == "pass" and payload["feature"] == "cli_ok_feat"
    assert (scratch / "strategy_search" / "custom_features" / "cli_ok_feat.py").is_file()
    assert not (scratch / "strategy_search" / "_drafts" / "cli_ok_feat.py").exists()
    assert "objectstorage" not in proc_ok.stdout and "objectstorage" not in proc_ok.stderr

    # Gate 1 failure via CLI -> exit 1, strict 4-key JSON, draft retained, no URL leak
    _stage2c_write_draft(
        scratch / "strategy_search",
        "cli_fail_feat",
        "    return pd.DataFrame({'cli_fail_feat': df['mid_close'].cumsum()}, index=df.index)",
        periods=[],
        warmup_bars=0,
    )
    proc_fail = subprocess.run(
        [sys.executable, "-m", "data_layer.cli", "check-feature", "cli_fail_feat"],
        cwd=scratch,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc_fail.returncode == 1, f"stdout={proc_fail.stdout} stderr={proc_fail.stderr}"
    fail_payload = json.loads(proc_fail.stdout, parse_constant=lambda c: (_ for _ in ()).throw(ValueError(c)))
    assert set(fail_payload.keys()) == {"status", "feature", "failed_gate", "reason"}
    assert fail_payload["status"] == "fail" and fail_payload["feature"] == "cli_fail_feat"
    assert fail_payload["failed_gate"] == "gate_1"
    assert (scratch / "strategy_search" / "_drafts" / "cli_fail_feat.py").is_file()
    assert not (scratch / "strategy_search" / "custom_features" / "cli_fail_feat.py").exists()
    assert "objectstorage" not in proc_fail.stdout and "objectstorage" not in proc_fail.stderr


# ---------------------------------------------------------------------------
# v2.5.5 hardening regressions (Gate 1/2/3, R01, R03, D-1/D-2/R04)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("label", "code"),
    [
        ("builtins_subscript_open", "def compute(df):\n    return __builtins__['open']('x')\n"),
        ("np_ctypeslib_ctypes", "import numpy as np\ndef compute(df):\n    return np.ctypeslib.ctypes\n"),
        ("np_format_open_memmap", "import numpy as np\ndef compute(df):\n    return np.lib.format.open_memmap('x')\n"),
        (
            "np_format_write_array",
            "import numpy as np\ndef compute(df):\n    return np.lib.format.write_array('x', 1)\n",
        ),
        ("pd_compat_sys_modules", "import pandas as pd\ndef compute(df):\n    return pd.compat.sys.modules['os']\n"),
        ("import_from_alias_dunder", "from math import sin as __builtins__\ndef compute(df):\n    return df\n"),
        ("shift_method_alias", "def compute(df):\n    shift_fn = df['mid_close'].shift\n    return shift_fn(-1)\n"),
        (
            "rolling_method_alias",
            "def compute(df):\n    roll_fn = df['mid_close'].rolling\n    return roll_fn(24, center=True)\n",
        ),
        ("ewm_list_subscript_call", "def compute(df):\n    return [df['mid_close'].ewm][0](span=24, adjust=False)\n"),
    ],
)
def test_gate1_v255_hardening_red_cases(label: str, code: str) -> None:
    from data_layer.gates import check_gate1

    res = check_gate1(code)
    assert not res.ok and res.failed_gate == "gate_1", f"expected gate_1 failure for {label}, got {res}"


def test_gate1_v255_local_single_underscore_still_allowed() -> None:
    from data_layer.gates import check_gate1

    code = (
        "import talib\n"
        "import pandas as pd\n"
        "def compute(df):\n"
        "    def _span(hi, lo):\n"
        "        return hi - lo\n"
        "    m, _s, _h = talib.MACD(df['mid_close'].to_numpy(), fastperiod=12, slowperiod=24, signalperiod=12)\n"
        "    return pd.DataFrame({'x': _span(df['mid_high'], df['mid_low']) + m}, index=df.index)\n"
    )
    res = check_gate1(code)
    assert res.ok, f"expected valid single-underscore identifiers to pass gate_1, got {res}"


@pytest.mark.parametrize(
    ("label", "body"),
    [
        (
            "talib_attr_alias",
            "import talib\n"
            + _make_stage2b_py(
                "    rsi_fn = talib.RSI\n"
                "    return pd.DataFrame({'g2_bad': rsi_fn(df['mid_close'], timeperiod=13)}, index=df.index)",
                name="g2_bad",
                periods=[12],
                warmup_bars=12,
            ),
        ),
        (
            "talib_from_import_alias",
            "from talib import RSI\n"
            + _make_stage2b_py(
                "    fn = RSI\n"
                "    return pd.DataFrame({'g2_bad': fn(df['mid_close'], 13)}, index=df.index)",
                name="g2_bad",
                periods=[12],
                warmup_bars=12,
            ),
        ),
        (
            "ewm_method_alias",
            _make_stage2b_py(
                "    ewm_fn = df['mid_close'].ewm\n"
                "    return pd.DataFrame({'g2_bad': ewm_fn(span=24, adjust=True)}, index=df.index)",
                name="g2_bad",
                periods=[24],
                warmup_bars=24,
            ),
        ),
    ],
)
def test_gate2_v255_alias_bypasses_rejected(label: str, body: str) -> None:
    from data_layer.gates import check_gate1, check_gate2
    from data_layer.talib_registry import all_column_names

    p = 24 if "ewm" in label else 12
    md = _make_stage2b_md(name="g2_bad", periods=[p], warmup_bars=p)
    g1 = check_gate1(body)
    g2 = check_gate2(md, body, feature_name="g2_bad", existing_talib_cols=frozenset(all_column_names()))
    assert (not g1.ok) or (not g2.ok), f"expected Gate 1/2 rejection for {label}"
    if g1.ok:
        assert g2.failed_gate == "gate_2"


@pytest.mark.parametrize("bad_outputs", [[[]], [{}]])
def test_gate2_v255_non_string_outputs_return_gate2_no_typeerror(bad_outputs: list[object]) -> None:
    from data_layer.gates import check_gate2
    from data_layer.talib_registry import all_column_names

    md = (
        "```yaml\n"
        "name: bad_out\n"
        'timeframe: "5m"\n'
        "periods: []\n"
        'depends_on: ["mid_close"]\n'
        f"outputs: {json.dumps(bad_outputs)}\n"
        "warmup_bars: 0\n"
        "degenerate_fill:\n"
        '  note: "test"\n'
        "```\n"
    )
    py = (
        "import pandas as pd\n"
        f"META = {{\n"
        '    "name": "bad_out",\n'
        '    "timeframe": "5m",\n'
        '    "periods": [],\n'
        '    "depends_on": ["mid_close"],\n'
        f'    "outputs": {bad_outputs!r},\n'
        '    "warmup_bars": 0,\n'
        "}\n"
        "def compute(df):\n"
        "    return df\n"
    )
    res = check_gate2(md, py, feature_name="bad_out", existing_talib_cols=frozenset(all_column_names()))
    assert not res.ok and res.failed_gate == "gate_2"


def test_gate3_sandbox_child_env_minimal_allowlist(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import data_layer.gates as gates_mod
    from data_layer.gates import run_gate3_gate4_sandbox

    _, cfg, ws, _ = _stage2c_build_fixture(
        tmp_path / "env_case",
        symbols=("AUD_USD",),
        start=f"{TRAIN_START} 00:00:00",
        n_minutes=200 * 5,
        extra_2025=False,
    )
    _, py_path = _stage2c_write_draft(
        ws,
        "env_feat",
        "    return pd.DataFrame({'env_feat': df['mid_close'].rolling(12).mean()}, index=df.index)",
        periods=[12],
        warmup_bars=12,
    )
    monkeypatch.setenv("DUMMY_SECRET_TEST", "should_not_leak")
    monkeypatch.setenv("QUANT_CONFIG", "/fake/config.yml")

    captured_env: dict[str, str] = {}

    def _fake_run(cmd: list[str], *, env: dict[str, str], **_kw: object) -> subprocess.CompletedProcess[str]:
        captured_env.update(env)
        req = json.loads(Path(cmd[3]).read_text(encoding="utf-8"))
        Path(req["result_path"]).write_text(
            json.dumps({"ok": True, "failed_gate": None, "reason": None}),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(gates_mod.subprocess, "run", _fake_run)
    sb = run_gate3_gate4_sandbox(
        py_path=py_path,
        duckdb_dir=cfg.paths.duckdb_dir,
        timeframe="5m",
        depends_on=("mid_close",),
        outputs=("env_feat",),
        warmup_bars=12,
    )
    assert sb.ok
    assert "DUMMY_SECRET_TEST" not in captured_env
    assert "QUANT_CONFIG" not in captured_env
    assert captured_env["OPENBLAS_NUM_THREADS"] == "1"
    assert captured_env["OMP_NUM_THREADS"] == "1"
    assert captured_env["MKL_NUM_THREADS"] == "1"
    assert captured_env["MALLOC_ARENA_MAX"] == "2"


def test_build_custom_exception_6_key_json_redacted(tmp_path: Path) -> None:
    from data_layer.build import run_build

    expected_keys = {"status", "build_id", "catalog_path", "stage", "warnings", "reason"}

    # 1. compute(df) raises ValueError with secret value & 2025-01-01 date
    _, cfg_rt, ws_rt, lock_rt = _stage2c_build_fixture(
        tmp_path / "rt_exc",
        symbols=("EUR_USD",),
        start="2020-06-29 00:00:00",
        n_minutes=300,
        extra_2025=False,
    )
    (ws_rt / "custom_features" / "boom_compute.md").write_text(
        _make_stage2b_md(name="boom_compute", periods=[], warmup_bars=0), encoding="utf-8"
    )
    (ws_rt / "custom_features" / "boom_compute.py").write_text(
        _make_stage2b_py(
            '    raise ValueError("secret 2025-01-01 999.9")',
            name="boom_compute",
            periods=[],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    res_rt, code_rt = run_build(cfg_rt, workspace_root=ws_rt, git_hash="a" * 40, requirements_lock_path=lock_rt)
    payload_rt = res_rt.to_dict()
    assert code_rt == 1
    assert set(payload_rt.keys()) == expected_keys
    assert payload_rt["status"] == "error"
    reason_rt = str(payload_rt["reason"])
    assert "boom_compute" in reason_rt and "EUR_USD" in reason_rt and "ValueError" in reason_rt
    assert "999.9" not in reason_rt and "2025-01-01" not in reason_rt

    # 2. Module top-level load raises RuntimeError with secret value & 2025-01-01 date
    _, cfg_ld, ws_ld, lock_ld = _stage2c_build_fixture(
        tmp_path / "ld_exc",
        symbols=("EUR_USD",),
        start="2020-06-29 00:00:00",
        n_minutes=300,
        extra_2025=False,
    )
    (ws_ld / "custom_features" / "boom_load.md").write_text(
        _make_stage2b_md(name="boom_load", periods=[], warmup_bars=0), encoding="utf-8"
    )
    (ws_ld / "custom_features" / "boom_load.py").write_text(
        'import pandas as pd\n'
        'META = {\n'
        '    "name": "boom_load",\n'
        '    "timeframe": "5m",\n'
        '    "periods": [],\n'
        '    "depends_on": ["mid_close"],\n'
        '    "outputs": ["boom_load"],\n'
        '    "warmup_bars": 0,\n'
        '}\n'
        'raise RuntimeError("secret 2025-01-01 999.9")\n'
        "def compute(df):\n"
        "    return pd.DataFrame({'boom_load': df['mid_close']}, index=df.index)\n",
        encoding="utf-8",
    )
    res_ld, code_ld = run_build(cfg_ld, workspace_root=ws_ld, git_hash="a" * 40, requirements_lock_path=lock_ld)
    payload_ld = res_ld.to_dict()
    assert code_ld == 1
    assert set(payload_ld.keys()) == expected_keys
    assert payload_ld["status"] == "error"
    reason_ld = str(payload_ld["reason"])
    assert "boom_load" in reason_ld and "RuntimeError" in reason_ld
    assert "999.9" not in reason_ld and "2025-01-01" not in reason_ld


def test_build_recursive_custom_feature_leading_nan_slice(tmp_path: Path) -> None:
    from data_layer.build import run_build

    _, cfg, ws, lock = _make_stage2b_config(tmp_path / "rec_slice")
    _write_table(
        make_raw_1m(symbols=("EUR_USD",), start="2020-06-29 00:00:00", n_minutes=320 * 5),
        cfg.paths.raw_parquet_dir / "eur.parquet",
    )
    (ws / "custom_features" / "rec_ema.md").write_text(
        _make_stage2b_md(name="rec_ema", periods=[240], depends_on=["ema_240"], warmup_bars=240),
        encoding="utf-8",
    )
    (ws / "custom_features" / "rec_ema.py").write_text(
        _make_stage2b_py(
            "    x = df['ema_240'].to_numpy(dtype=np.float64)\n"
            "    out = np.zeros(len(x), dtype=np.float64)\n"
            "    out[0] = x[0]\n"
            "    for i in range(1, len(x)):\n"
            "        out[i] = 0.9 * out[i - 1] + 0.1 * x[i]\n"
            "    return pd.DataFrame({'rec_ema': out}, index=df.index)",
            name="rec_ema",
            periods=[240],
            depends_on=["ema_240"],
            warmup_bars=240,
        ),
        encoding="utf-8",
    )
    res, code = run_build(cfg, workspace_root=ws, git_hash="a" * 40, requirements_lock_path=lock)
    assert code == 0 and res.status == "ok", f"build failed: {res}"
    t5 = pq.read_table(cfg.paths.wide_parquet_dir / "features_5m.parquet", columns=["rec_ema"])
    col = t5.column("rec_ema").combine_chunks()
    assert col.null_count == 239
    null_flags = col.is_null().to_pylist()
    assert all(null_flags[:239])
    assert sum(not f for f in null_flags) > 0


def test_build_two_phase_commit_preserves_history_on_failures(tmp_path: Path) -> None:
    from data_layer.build import run_build
    from data_layer.duckdb_util import open_duckdb

    _, cfg, ws, lock = _stage2c_build_fixture(
        tmp_path / "two_phase",
        symbols=("EUR_USD",),
        start=f"{TRAIN_START} 00:00:00",
        n_minutes=100 * 5,
        extra_2025=True,
    )
    bid_path = cfg.paths.wide_parquet_dir / "BUILD_ID"
    train_db = cfg.paths.duckdb_dir / "train.duckdb"
    blind_db = cfg.paths.duckdb_dir / "blind.duckdb"
    f5_path = cfg.paths.wide_parquet_dir / "features_5m.parquet"
    f5_tmp = cfg.paths.wide_parquet_dir / "features_5m.parquet.tmp"
    f1_tmp = cfg.paths.wide_parquet_dir / "features_1h.parquet.tmp"

    old_bid = bid_path.read_text(encoding="utf-8")
    with open_duckdb(train_db, read_only=True) as con_t:
        train_rows_0 = int(con_t.execute("SELECT COUNT(*) FROM features_5m").fetchone()[0])
    with open_duckdb(blind_db, read_only=True) as con_b:
        blind_rows_0 = int(con_b.execute("SELECT COUNT(*) FROM features_5m").fetchone()[0])
    f5_rows_0 = pq.read_metadata(f5_path).num_rows
    assert train_rows_0 > 0 and blind_rows_0 > 0 and f5_rows_0 > 0

    # (a) Custom feature producing inf -> fails during .tmp build, preserves old artifacts
    bad_md = ws / "custom_features" / "bad_inf.md"
    bad_py = ws / "custom_features" / "bad_inf.py"
    bad_md.write_text(_make_stage2b_md(name="bad_inf", periods=[], warmup_bars=0), encoding="utf-8")
    bad_py.write_text(
        _make_stage2b_py(
            "    return pd.DataFrame({'bad_inf': np.full(len(df), np.inf, dtype=np.float64)}, index=df.index)",
            name="bad_inf",
            periods=[],
            warmup_bars=0,
        ),
        encoding="utf-8",
    )
    res_a, code_a = run_build(cfg, workspace_root=ws, git_hash="b" * 40, requirements_lock_path=lock)
    assert code_a == 1 and res_a.status == "error"
    assert not f5_tmp.exists() and not f1_tmp.exists()
    assert bid_path.exists() and bid_path.read_text(encoding="utf-8") == old_bid
    with open_duckdb(train_db, read_only=True) as con_t:
        assert int(con_t.execute("SELECT COUNT(*) FROM features_5m").fetchone()[0]) == train_rows_0
    with open_duckdb(blind_db, read_only=True) as con_b:
        assert int(con_b.execute("SELECT COUNT(*) FROM features_5m").fetchone()[0]) == blind_rows_0

    # (b) Remove bad feature, add missing-column bad.parquet -> fails at raw_validate, preserves old artifacts
    bad_md.unlink()
    bad_py.unlink()
    bad_raw = cfg.paths.raw_parquet_dir / "bad.parquet"
    pq.write_table(pa.table({"symbol": ["EUR_USD"]}), bad_raw)
    res_b, code_b = run_build(cfg, workspace_root=ws, git_hash="c" * 40, requirements_lock_path=lock)
    assert code_b == 1 and res_b.status == "error" and res_b.stage == "raw_validate"
    assert bid_path.exists() and bid_path.read_text(encoding="utf-8") == old_bid
    with open_duckdb(train_db, read_only=True) as con_t:
        assert int(con_t.execute("SELECT COUNT(*) FROM features_5m").fetchone()[0]) == train_rows_0
    with open_duckdb(blind_db, read_only=True) as con_b:
        assert int(con_b.execute("SELECT COUNT(*) FROM features_5m").fetchone()[0]) == blind_rows_0

    # (c) Empty raw_parquet_dir -> fails at raw_validate, preserves old BUILD_ID and features_5m.parquet
    for rf in list(cfg.paths.raw_parquet_dir.glob("*.parquet")):
        rf.unlink()
    res_c, code_c = run_build(cfg, workspace_root=ws, git_hash="d" * 40, requirements_lock_path=lock)
    assert code_c == 1 and res_c.status == "error" and res_c.stage == "raw_validate"
    assert bid_path.exists() and bid_path.read_text(encoding="utf-8") == old_bid
    assert pq.read_metadata(f5_path).num_rows == f5_rows_0
