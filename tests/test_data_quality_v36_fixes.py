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
