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

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data_layer.config import ConfigError, file_digest, load_config, redact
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
