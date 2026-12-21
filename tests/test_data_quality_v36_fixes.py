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
