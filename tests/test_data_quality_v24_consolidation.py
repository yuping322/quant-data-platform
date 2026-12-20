"""Unit tests for v2.4 analysis_v2 -> qdata data_quality consolidation & contract_guard."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from qdata.data_quality import (
    ContractViolationError,
    FreshnessInfo,
    SourceStatus,
    assert_table_contract,
    check_sources,
    get_freshness,
    is_stale,
    run_comparison,
    score_for_days_since,
    status_for_days_since,
)
from qdata.data_quality._new_stack_shim import _SourceAdapter


def test_freshness_scoring_and_coarse_parquet(tmp_path: Path) -> None:
    assert score_for_days_since(None) == 0.0
    assert score_for_days_since(1) == 1.0
    assert score_for_days_since(5) == 0.8
    assert score_for_days_since(15) == 0.5
    assert score_for_days_since(60) == 0.2
    assert score_for_days_since(120) == 0.0
    assert status_for_days_since(None) == "empty"
    assert status_for_days_since(2) == "fresh"
    assert status_for_days_since(15) == "aging"
    assert status_for_days_since(120) == "stale"
    assert is_stale(10, "daily", n_partitions=10) is True
    assert is_stale(10, "daily", n_partitions=2) is False

    # Coarse Parquet shard fallback
    today_str = datetime.now(timezone.utc).date().isoformat()
    tbl_dir = tmp_path / "stock_daily"
    tbl_dir.mkdir()
    pd.DataFrame({"symbol": ["000001.SZ"], "date": [today_str]}).to_parquet(
        tbl_dir / "2026_12.parquet", index=False
    )
    info = get_freshness(tbl_dir, layer="daily")
    assert isinstance(info, FreshnessInfo)
    assert info.latest_date == today_str
    assert info.status == "fresh"
    assert info.score == 1.0


def test_freshness_hive_partitions(tmp_path: Path) -> None:
    d = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    tbl_dir = tmp_path / "stock_daily"
    (tbl_dir / f"date={d}").mkdir(parents=True)
    info = get_freshness(tbl_dir, layer="daily")
    assert info.latest_date == d
    assert info.status == "fresh"


def test_availability_check_sources_mocked() -> None:
    class _FakeSrc:
        def is_available(self) -> bool:
            return True

    with patch("qdata.data_quality.sources.create_source", return_value=_FakeSrc()):
        res = check_sources(["mock_src"], per_source_timeout=2.0)
    assert "mock_src" in res
    assert isinstance(res["mock_src"], SourceStatus)
    assert res["mock_src"].available is True
    assert res["mock_src"].error is None


def test_new_stack_shim_adapter() -> None:
    class _FakeNewSource:
        def validate_token(self) -> None:
            return None

        def fetch(self, table, start, end, symbols, adjust):
            sym = (symbols or ["000001.SZ"])[0]
            return pd.DataFrame({"symbol": [sym, sym, sym], "close": [10.0, 11.0, 12.0]})

    adapter = _SourceAdapter("fake", _FakeNewSource())
    assert adapter.is_available() is True
    df = adapter.get_stock_daily("000001.SZ", count=2)
    assert len(df) == 2
    with pytest.raises(NotImplementedError):
        adapter.get_nonexistent_table_xyz()


def test_contract_guard_pass_and_fail_fast() -> None:
    # 1. Valid canonical stock_valuation frame (in 元 / 股)
    valid = pd.DataFrame({
        "symbol": ["000001.SZ", "600519.SH"],
        "date": [date(2026, 12, 18), date(2026, 12, 18)],
        "pub_date": [None, None],
        "pe_ratio": [5.5, 22.1],
        "pe_ttm": [5.4, 21.8],
        "pb_ratio": [0.5, 8.2],
        "ps_ratio": [1.8, 10.5],
        "pcf_ratio": [None, None],
        "peg_ratio": [None, None],
        "market_cap": [2.36e11, 1.80e12],
        "circulating_market_cap": [2.36e11, 1.80e12],
        "total_shares": [1.94e10, 1.256e9],
        "circulating_shares": [1.94e10, 1.256e9],
        "dv_ratio": [4.9, 3.1],
        "dv_ttm": [5.0, 3.2],
        "turnover_ratio": [0.6, 0.3],
        "_source": ["tushare", "tushare"],
    })
    out = assert_table_contract("stock_valuation", valid)
    assert len(out) == 2

    # 2. Fail-Fast on Tushare 万元 unit anomaly
    bad_unit = valid.copy()
    bad_unit["market_cap"] = [2.36e7, 1.80e7]
    with pytest.raises(ContractViolationError, match="unit anomaly"):
        assert_table_contract("stock_valuation", bad_unit)

    # 3. Fail-Fast on missing canonical column
    missing_col = valid.drop(columns=["pb_ratio"])
    with pytest.raises(ContractViolationError, match="missing canonical schema cols"):
        assert_table_contract("stock_valuation", missing_col)

    # 4. Fail-Fast on duplicate primary key
    dup_pk = pd.concat([valid.iloc[[0]], valid.iloc[[0]]], ignore_index=True)
    with pytest.raises(ContractViolationError):
        assert_table_contract("stock_valuation", dup_pk)

    # 5. Unregistered table
    with pytest.raises(ContractViolationError, match="Unregistered"):
        assert_table_contract("nonexistent_table_xyz", valid)


def test_comparison_runner_smoke() -> None:
    from qdata.data_quality.sources import FetchResult

    df = pd.DataFrame({
        "date": ["2026-12-18"],
        "open": [12.0], "high": [12.3], "low": [11.9], "close": [12.16],
        "volume": [100000.0], "amount": [1216000.0],
    })
    fake_res = {
        "tushare": FetchResult(source="tushare", data=df, elapsed=0.1),
        "akshare": FetchResult(source="akshare", data=df.copy(), elapsed=0.1),
    }
    with patch("qdata.data_quality.comparison_runner.fetch_from_sources", return_value=fake_res):
        summaries = run_comparison("stock_daily", ["000001.SZ"], sources=["tushare", "akshare"])
    assert len(summaries) == 1
    assert summaries[0].symbol == "000001.SZ"


def test_audit_check_renames_skips_when_canonical_coexists():
    """Supplementary columns (e.g. pe_ttm alongside pe_ratio) must not trigger column_rename."""
    from qdata.data_quality.audit import _check_renames

    issues = []
    cols = {"symbol", "date", "pe_ratio", "pe_ttm", "pb_ratio"}
    schema_def = {"symbol": "string", "date": "date", "pe_ratio": "float64", "pb_ratio": "float64"}
    renames = _check_renames(issues, "stock_valuation", "2026-12-01", cols, schema_def)
    assert renames == {}
    assert issues == []

    # When pe_ratio is actually missing, pe_ttm -> pe_ratio should still be flagged
    issues_missing = []
    renames_missing = _check_renames(
        issues_missing,
        "stock_valuation",
        "2026-12-01",
        {"symbol", "date", "pe_ttm", "pb_ratio"},
        schema_def,
    )
    assert renames_missing == {"pe_ttm": "pe_ratio"}
    assert len(issues_missing) == 1
    assert issues_missing[0].check == "column_rename"


def test_audit_fix_partition_writes_zstd_and_guards_duplicate_rename(tmp_path):
    """fix_partition must write ZSTD and skip renames that would collide with existing columns."""
    import pandas as pd
    import pyarrow.parquet as pq

    from qdata.data_quality.audit import Issue, fix_partition

    p = tmp_path / "sample.parquet"
    pd.DataFrame(
        {"symbol": ["000001"], "pe_ratio": [10.0], "pe_ttm": [11.0], "_source": ["tushare"]}
    ).to_parquet(p, index=False, compression="snappy")

    issues = [
        Issue(
            table="stock_valuation", partition="2026-12-01", check="column_rename",
            severity="high", detail="rename", fixable=True, fix_applied=False,
            before={"pe_ttm": "pe_ratio"},
        ),
        Issue(
            table="stock_valuation", partition="2026-12-01", check="symbol_format",
            severity="high", detail="raw symbol", fixable=True, fix_applied=False,
            before=["000001"],
        ),
    ]
    audit_log = []
    fixes = fix_partition(issues, "stock_valuation", "2026-12-01", p, audit_log)
    assert fixes >= 1
    pf = pq.ParquetFile(p)
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    df_out = pd.read_parquet(p)
    assert list(df_out.columns).count("pe_ratio") == 1
    assert "pe_ttm" in df_out.columns
