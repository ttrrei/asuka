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
