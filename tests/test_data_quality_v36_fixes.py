"""Regression tests for v3.6 DQ & BSE market_prefix fixes."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qdata.core.market_rules import market_prefix
from qdata.data_quality import audit, freshness
from qdata.data_quality._layout import DEFAULT_DATE_COLS, extract_latest_date
from qdata.data_quality.recent_range import verify_recent_range


@pytest.mark.parametrize(
    ("symbol", "expected"),
    [
        ("920071.BJ", "bj"),
        ("835305.BJ", "bj"),
        ("430047.BJ", "bj"),
        ("870299", "bj"),
        ("920978", "bj"),
        ("600519.SH", "sh"),
        ("688230.SH", "sh"),
        ("600000", "sh"),
        ("000001.SZ", "sz"),
        ("300750.SZ", "sz"),
        ("000001", "sz"),
    ],
)
def test_market_prefix_handles_bse_sse_szse(symbol: str, expected: str) -> None:
    assert market_prefix(symbol) == expected
    assert market_prefix(symbol, uppercase=True) == expected.upper()


def test_audit_check_symbol_allows_sse_private_convertible_bonds() -> None:
    df = pd.DataFrame({"symbol": ["110059.SH", "123045.SZ", "99SAQ2.SH", "99SGG6.SH"]})
    issues: list[audit.Issue] = []
    audit._check_symbol(issues, "convert_bond_list", "convert_bond_list", df)
    assert issues == []

    # Invalid symbol on convert_bond_list is still flagged
    df_bad = pd.DataFrame({"symbol": ["99SAQ2.SH", "BADSYM"]})
    issues_bad: list[audit.Issue] = []
    audit._check_symbol(issues_bad, "convert_bond_list", "convert_bond_list", df_bad)
    assert len(issues_bad) == 1
    assert issues_bad[0].before == ["BADSYM"]


def test_audit_tables_falls_back_to_coarse_yearly_quarterly_file(tmp_path: Path) -> None:
    fi_dir = tmp_path / "quarterly" / "financial_income"
    fi_dir.mkdir(parents=True)
    tbl = pa.table(
        {
            "symbol": ["000001.SZ"],
            "report_date": pa.array([date(2026, 9, 30)], type=pa.date32()),
            "pub_date": pa.array(["2026-10-30"], type=pa.string()),
            "operating_revenue": [100.0],
        }
    )
    pq.write_table(tbl, fi_dir / "2026.parquet", compression="zstd")

    audits, _ = audit.audit_tables(["financial_income"], market_root=tmp_path)
    assert len(audits) == 1
    assert audits[0].partitions_scanned == 1
    checks = {i.check for i in audits[0].issues}
    assert "date_type" in checks


def test_layout_prefers_fetch_date_over_list_date(tmp_path: Path) -> None:
    assert DEFAULT_DATE_COLS.index("fetch_date") < DEFAULT_DATE_COLS.index("list_date")
    p = tmp_path / "concept_list.parquet"
    df = pd.DataFrame(
        {
            "concept_code": ["885001.TI"],
            "list_date": ["2026-07-31"],
            "fetch_date": [date(2026, 12, 21)],
        }
    )
    df.to_parquet(p, index=False, compression="zstd")
    latest, n = extract_latest_date(p)
    assert latest == date(2026, 12, 21)
    assert n == 1


def test_freshness_forward_looking_tables(tmp_path: Path) -> None:
    cal = tmp_path / "trading_calendar.parquet"
    pd.DataFrame({"date": [date(2028, 12, 31)]}).to_parquet(cal, index=False)
    info = freshness.get_freshness(cal, layer="meta")
    assert info.status == "forward_looking"
    assert info.score == 1.0

    other = tmp_path / "stock_daily.parquet"
    pd.DataFrame({"date": [date(2028, 12, 31)]}).to_parquet(other, index=False)
    info_other = freshness.get_freshness(other, layer="daily")
    assert info_other.status == "future_date"
    assert info_other.score == 0.0


def test_recent_range_accepts_none_source_root(tmp_path: Path) -> None:
    # Should not reference hardcoded /Users/yuping path
    res = verify_recent_range("2026-12-01", "2026-12-02", source_root=None, market_root=tmp_path)
    assert res["expected_trading_days"] == ["2026-12-01", "2026-12-02"]
    assert res["usable"] is False


def test_all_symbols_txt_has_no_bogus_920_sh():
    """src/qdata/core/all_symbols.txt must not map 920xxx BSE stocks to .SH."""
    sym_file = Path(__file__).resolve().parents[1] / "src" / "qdata" / "core" / "all_symbols.txt"
    lines = [
        ln.strip()
        for ln in sym_file.read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.startswith("#")
    ]
    bogus = [s for s in lines if s.startswith("920") and s.endswith(".SH")]
    assert bogus == [], f"Found bogus 920*.SH symbols: {bogus[:5]}"
    assert any(s.startswith("920") and s.endswith(".BJ") for s in lines)


def test_baostock_normalize_bse_all_prefixes():
    """BaoStock adapter must route 43/83/87/92/.BJ to bj.<code>."""
    from qdata.data.baostock_adapter import BaoStockDataSource

    ds = BaoStockDataSource.__new__(BaoStockDataSource)
    assert ds._normalize_symbol("920002.BJ") == "bj.920002"
    assert ds._normalize_symbol("430047.BJ") == "bj.430047"
    assert ds._normalize_symbol("830799") == "bj.830799"
    assert ds._normalize_symbol("600519.SH") == "sh.600519"
    assert ds._normalize_symbol("000001.SZ") == "sz.000001"


def test_audit_detects_and_fixes_arrow_null_type(tmp_path):
    """audit_partition flags Arrow null-typed columns and fix_partition casts them to concrete types."""
    from datetime import datetime

    import pyarrow as pa
    import pyarrow.parquet as pq

    from qdata.data_quality.audit import audit_partition, fix_partition
    from qdata.schemas import TABLES

    pp = tmp_path / "fund_list.parquet"
    tbl = pa.table({
        "fund_code": pa.array(["510300.SH", "510500.SH"]),
        "name": pa.array(["300ETF", "500ETF"]),
        "fund_type": pa.array(["ETF", "ETF"]),
        "management": pa.array(["A", "B"]),
        "custodian": pa.array(["C", "D"]),
        "issue_date": pa.array([None, None], type=pa.date32()),
        "found_date": pa.array([None, None], type=pa.date32()),
        "invest_type": pa.array(["指数", "指数"]),
        "fetch_date": pa.array([datetime(2026, 12, 20).date()] * 2, type=pa.date32()),
        "_source": pa.array(["tushare", "tushare"]),
        "list_date": pa.nulls(2, type=pa.null()),
        "trustee": pa.nulls(2, type=pa.null()),
    })
    pq.write_table(tbl, pp, compression="zstd")

    meta = TABLES.get("fund_list")
    issues = audit_partition("fund_list", meta, "fund_list", pp, datetime(2026, 12, 21), True, True)
    null_issues = [i for i in issues if i.check == "arrow_null_type"]
    assert len(null_issues) == 1
    assert set(null_issues[0].before) == {"list_date", "trustee"}

    audit_log = []
    fixes = fix_partition(issues, "fund_list", "fund_list", pp, audit_log)
    assert fixes >= 1

    pf_after = pq.ParquetFile(pp)
    assert [f.name for f in pf_after.schema_arrow if pa.types.is_null(f.type)] == []
    assert pa.types.is_date32(pf_after.schema_arrow.field("list_date").type)
    assert pa.types.is_string(pf_after.schema_arrow.field("trustee").type)


def test_score_consistency_offline_reads_local_parquet(tmp_path):
    """score_consistency(offline=True, market_root=...) runs purely from local Parquet with zero API calls."""
    import pandas as pd

    from qdata.data_quality.scoring_rules import score_consistency

    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    for d, c in [("2026-12-17", 10.0), ("2026-12-18", 10.2), ("2026-12-21", 10.1)]:
        pd.DataFrame({
            "symbol": ["000001.SZ", "600519.SH"],
            "date": [d, d],
            "close": [c, c * 10],
        }).to_parquet(sd_dir / f"{d}.parquet", index=False, compression="zstd")

    res = score_consistency(n_symbols=5, offline=True, market_root=tmp_path)
    assert "error" not in res
    assert res["weight"] == 0.10


def test_inventory_counts_non_symbol_entity_ids(tmp_path):
    """inventory._sample_parquet counts etf_code / bond_code when symbol column is absent."""
    import pandas as pd

    from qdata.data_quality.inventory import _sample_parquet

    etf_dir = tmp_path / "etf_hist"
    etf_dir.mkdir()
    pd.DataFrame({
        "etf_code": ["510300.SH", "510500.SH", "512890.SH"],
        "date": ["2026-12-18"] * 3,
        "close": [4.0, 6.0, 1.2],
    }).to_parquet(etf_dir / "2026.parquet", index=False, compression="zstd")

    rows, syms, samples, corrupt = _sample_parquet(etf_dir)
    assert rows == 3
    assert len(syms) == 3
    assert samples == 1
    assert corrupt == 0


def test_write_atomic_parquet_zstd_default_no_arrow_null_and_date32_coercion(tmp_path):
    """Framework SSoT: write_atomic_parquet defaults to ZSTD, eliminates ALL Arrow null types, and coerces string dates to date32."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qdata.core.store.parquet import AtomicWriter, write_atomic_parquet

    assert AtomicWriter(tmp_path).compression == "zstd"

    df = pd.DataFrame(
        {
            "symbol": ["600000.SH", "920002.BJ"],
            "pub_date": ["2025-04-30", "2025-08-30"],
            "list_date": [None, None],
            "exp_return": [None, None],
            "extra_all_null": [None, None],
        }
    )
    schema = {
        "symbol": "string",
        "pub_date": "date",
        "list_date": "date",
        "exp_return": "float64",
    }
    out = tmp_path / "canonical.parquet"
    write_atomic_parquet(df, out, schema=schema)

    pf = pq.ParquetFile(out)
    # 1. Default compression is ZSTD
    codecs = {
        pf.metadata.row_group(rg).column(c).compression.upper()
        for rg in range(pf.metadata.num_row_groups)
        for c in range(pf.metadata.num_columns)
    }
    assert codecs == {"ZSTD"}
    # 2. Zero Arrow null columns (even for untyped extra columns)
    assert [f.name for f in pf.schema_arrow if pa.types.is_null(f.type)] == []
    # 3. Concrete types match schema + fallback
    assert pf.schema_arrow.field("pub_date").type == pa.date32()
    assert pf.schema_arrow.field("list_date").type == pa.date32()
    assert pf.schema_arrow.field("exp_return").type == pa.float64()
    assert pf.schema_arrow.field("extra_all_null").type == pa.string()


def test_quality_physical_health_ssot_detects_arrow_null_type(tmp_path):
    """Framework SSoT: Layer-1 quality.physical.check_parquet_physical_health catches Arrow null columns."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qdata.quality.physical import check_parquet_physical_health

    p = tmp_path / "has_null.parquet"
    tbl = pa.table(
        {
            "symbol": pa.array(["000001.SZ"], type=pa.string()),
            "trustee": pa.array([None], type=pa.null()),
        }
    )
    pq.write_table(tbl, p, compression="zstd")

    issues = check_parquet_physical_health(p)
    codes = {i.code for i in issues}
    assert "arrow_null_type" in codes


def test_symbol_and_market_prefix_ssot_handles_bse_920_etf_51_bshare_900_and_bjse():
    """Framework SSoT: market_prefix, normalize_symbol, JoinQuant, and TickFlow agree on 920xxx/900xxx/510xxx/.BJSE."""
    from qdata.core.field_mapping import normalize_symbol
    from qdata.core.market_rules import market_prefix
    from qdata.data.joinquant_adapter import JoinQuantDataSource
    from qdata.data.tickflow_adapter import _symbol_to_tickflow

    assert market_prefix("920002") == "bj"
    assert market_prefix("900901") == "sh"
    assert market_prefix("510300") == "sh"
    assert market_prefix("159915") == "sz"
    assert market_prefix("430047") == "bj"
    assert market_prefix("835305.BJSE") == "bj"

    assert normalize_symbol("835305.BJSE") == "835305.BJ"
    assert normalize_symbol("920002.BJSE") == "920002.BJ"
    assert normalize_symbol("920002") == "920002.BJ"
    assert normalize_symbol("900901") == "900901.SH"
    assert normalize_symbol("510300") == "510300.SH"

    assert JoinQuantDataSource._to_jq_symbol("920002") == "920002.BJSE"
    assert JoinQuantDataSource._to_jq_symbol("900901") == "900901.XSHG"
    assert JoinQuantDataSource._to_jq_symbol("510300") == "510300.XSHG"
    assert JoinQuantDataSource._to_jq_symbol("920002.BJ") == "920002.BJSE"

    assert _symbol_to_tickflow("920002") == "920002.BJ"
    assert _symbol_to_tickflow("900901") == "900901.SH"
    assert _symbol_to_tickflow("510300") == "510300.SH"


def test_write_table_uses_zstd_and_no_arrow_null(tmp_path):
    """Framework SSoT: core.utils.write_table routes through write_atomic_parquet (ZSTD + no Arrow null)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from qdata.core.utils import write_table

    p = tmp_path / "out.parquet"
    write_table(pd.DataFrame({"a": [1, 2], "empty_col": [None, None]}), str(p))
    pf = pq.ParquetFile(p)
    codecs = {
        pf.metadata.row_group(0).column(c).compression.upper()
        for c in range(pf.metadata.num_columns)
    }
    assert codecs == {"ZSTD"}
    assert [f.name for f in pf.schema_arrow if pa.types.is_null(f.type)] == []


def test_staging_import_has_no_hardcoded_personal_home():
    """Framework hygiene: staging_import.py must not hardcode /Users/yuping."""
    src = Path("src/qdata/data_download/staging_import.py").read_text(encoding="utf-8")
    assert "/Users/yuping" not in src


def test_qdata_cli_module_is_directly_executable():
    """Regression: python -m qdata.cli --help must succeed via qdata/cli/__main__.py."""
    import subprocess
    import sys

    proc = subprocess.run(
        [sys.executable, "-m", "qdata.cli", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "usage:" in proc.stdout.lower()


def test_doctor_collect_report_standalone_no_parse_error(tmp_path, monkeypatch):
    """Regression: standalone doctor.collect_report() works with zero parse_error."""
    import shutil

    import qdata.core.config as qcfg
    from qdata.core.store.parquet import write_atomic_parquet
    from qdata.data_quality import doctor

    meta_dir = tmp_path / "meta"
    meta_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "date": [pd.Timestamp("2026-12-21")],
                "is_trading_day": [True],
                "fetch_date": [pd.Timestamp("2026-12-21")],
                "_source": ["tushare"],
            }
        ),
        meta_dir / "trading_calendar.parquet",
        schema={
            "date": "date",
            "is_trading_day": "bool",
            "fetch_date": "date",
            "_source": "string",
        },
    )
    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    monkeypatch.setattr(shutil, "which", lambda _name: None)

    rep = doctor.collect_report(max_lag_hours=48)
    assert not rep.schema_check.extra.get("parse_error")
    assert not rep.fields_check.extra.get("parse_error")
    assert not rep.freshness_check.extra.get("parse_error")
    assert rep.verdict == "HEALTHY"


def test_doctor_collect_report_standalone_with_uv_on_path(tmp_path, monkeypatch):
    """Regression: doctor.collect_report() stays HEALTHY even when `uv` is on PATH."""
    import shutil

    import qdata.core.config as qcfg
    from qdata.core.store.parquet import write_atomic_parquet
    from qdata.data_quality import doctor

    meta_dir = tmp_path / "meta"
    meta_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "date": [pd.Timestamp("2026-12-21")],
                "is_trading_day": [True],
                "fetch_date": [pd.Timestamp("2026-12-21")],
                "_source": ["tushare"],
            }
        ),
        meta_dir / "trading_calendar.parquet",
        schema={
            "date": "date",
            "is_trading_day": "bool",
            "fetch_date": "date",
            "_source": "string",
        },
    )
    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    monkeypatch.setattr(
        shutil, "which", lambda name: "/usr/bin/uv" if name == "uv" else None
    )

    rep = doctor.collect_report(max_lag_hours=48)
    assert not rep.schema_check.extra.get("parse_error")
    assert not rep.fields_check.extra.get("parse_error")
    assert not rep.freshness_check.extra.get("parse_error")
    assert rep.verdict == "HEALTHY"
