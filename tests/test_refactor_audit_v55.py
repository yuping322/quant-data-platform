"""Regression tests for v5.5 refactor audit (mixed daily/coarse shards, free providers, FullA scripts)."""

from __future__ import annotations

import importlib.util
import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from qdata.core.store.parquet import PartitionManager
from qdata.data.storage import StorageDataSource
from qdata.providers._free_utils import is_valid_secucode, normalize_cn_symbol, normalize_iso_date
from qdata.providers.eastmoney import EastMoneyF10Provider, EastMoneyMarketProvider
from qdata.providers.sina import SinaF10Provider
from qdata.providers.spi import ProviderRequest
from qdata.providers.tencent import TencentQuoteProvider


def _load_fulla():
    spec = importlib.util.spec_from_file_location(
        "fulla_v55", Path(__file__).parents[1] / "scripts/fulla_sessions.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_coarse_file_covers_partition_isolates_daily_shards(tmp_path: Path):
    assert PartitionManager.coarse_file_covers_partition("2026_12_25", "2026-12-25") is True
    assert PartitionManager.coarse_file_covers_partition("2026_12_24", "2026-12-25") is False
    assert PartitionManager.coarse_file_covers_partition("2026_12_24", "2026-12") is True
    assert PartitionManager.coarse_file_covers_partition("2026_12", "2026-12-25") is True
    assert PartitionManager.coarse_file_covers_partition("2026_Q4", "2026-12-25") is True

    assert PartitionManager.is_sub_bucket_match("2026_12_25", "2026-12-25") is True
    assert PartitionManager.is_sub_bucket_match("2026_12_24", "2026-12-25") is False

    # Verify resolve_coarse_bucket_path does NOT route 2026-12-25 into 2026_12_24.parquet
    tbl_dir = tmp_path / "daily" / "stock_daily"
    tbl_dir.mkdir(parents=True)
    pd.DataFrame({"date": [date(2026, 12, 18)]}).to_parquet(tbl_dir / "2026_Q4.parquet")
    pd.DataFrame({"date": [date(2026, 12, 24)]}).to_parquet(tbl_dir / "2026_12_24.parquet")
    pd.DataFrame({"date": [date(2026, 12, 25)]}).to_parquet(tbl_dir / "2026_12_25.parquet")

    pm = PartitionManager(tmp_path)
    matched = pm.list_coarse_partition_files("stock_daily", "daily", "date", "2026-12-25")
    assert [p.name for p in matched] == ["2026_12_25.parquet", "2026_Q4.parquet"]

    # If 2026_12_26 does not exist yet, resolve_coarse_bucket_path must pick 2026_Q4, never 2026_12_24
    target = pm.resolve_coarse_bucket_path("stock_daily", "daily", "date", "2026-12-26")
    assert target.name == "2026_Q4.parquet"


def test_audit_latest_shard_uses_actual_parquet_date_not_ascii_order(tmp_path: Path):
    from qdata.data_quality.audit import audit_tables

    tbl_dir = tmp_path / "daily" / "north_money"
    tbl_dir.mkdir(parents=True)
    today = date.today()
    old_day = date(2020, 1, 2)
    pd.DataFrame(
        {
            "date": [old_day],
            "sh_north_net_inflow": [1.0],
            "sz_north_net_inflow": [1.0],
            "north_net_inflow": [2.0],
            "south_net_inflow": [0.0],
            "net_inflow": [2.0],
            "_source": ["tushare"],
        }
    ).to_parquet(tbl_dir / f"{today.year}_Q4.parquet", compression="zstd")
    pd.DataFrame(
        {
            "date": [today],
            "sh_north_net_inflow": [1.0],
            "sz_north_net_inflow": [1.0],
            "north_net_inflow": [2.0],
            "south_net_inflow": [0.0],
            "net_inflow": [2.0],
            "_source": ["tushare"],
        }
    ).to_parquet(tbl_dir / f"{today.strftime('%Y_%m_%d')}.parquet", compression="zstd")

    audits, _ = audit_tables(["north_money"], do_fix=False, market_root=tmp_path)
    assert len(audits) == 1
    stale_issues = [i for i in audits[0].issues if i.check == "stale"]
    assert stale_issues == []


def test_free_utils_rejects_empty_and_normalizes_compact_dates():
    assert normalize_cn_symbol("") == ("", "", "")
    assert normalize_cn_symbol("   ") == ("", "", "")
    assert is_valid_secucode(normalize_cn_symbol("")[1]) is False
    assert is_valid_secucode(normalize_cn_symbol(".SH")[1]) is False
    assert is_valid_secucode(normalize_cn_symbol("../../evil")[1]) is False

    assert normalize_iso_date("20260101") == "2026-01-01"
    assert normalize_iso_date("2026-03-31 00:00:00") == "2026-03-31"
    assert normalize_iso_date(date(2026, 6, 30)) == "2026-06-30"
    assert normalize_iso_date(None) == ""


def test_free_providers_validate_symbols_and_compact_dates():
    called = False

    def fail_if_called(*_args, **_kwargs):
        nonlocal called
        called = True
        raise AssertionError("HTTP should not be invoked for invalid symbol")

    for prov, ds in (
        (EastMoneyF10Provider(http_get_json=fail_if_called), "financial_income"),
        (SinaF10Provider(http_get=fail_if_called), "financial_income"),
        (SinaF10Provider(http_get=fail_if_called), "stock_daily"),
        (TencentQuoteProvider(http_get=fail_if_called), "stock_valuation"),
        (TencentQuoteProvider(http_get=fail_if_called), "stock_daily"),
    ):
        for bad in ("", "   ", "../../etc/passwd", ".SH"):
            resp = prov.fetch(ProviderRequest(dataset=ds, instruments=(bad,)))
            assert resp.error is not None
            assert not called

    # Compact YYYYMMDD start/end must NOT drop 2026 rows via string comparison ("2026-03-31" < "20260101")
    em_payload = {
        "result": {
            "data": [
                {
                    "REPORT_DATE": "2026-03-31 00:00:00",
                    "NOTICE_DATE": "2026-04-28 00:00:00",
                    "TOTAL_OPERATE_INCOME": 100.0,
                }
            ]
        }
    }
    em = EastMoneyF10Provider(http_get_json=lambda _u, _p: (200, em_payload))
    res_em = em.fetch(
        ProviderRequest(
            dataset="financial_income",
            instruments=("600519.SH",),
            start="20260101",
            end="20261231",
        )
    )
    assert res_em.error is None
    assert len(res_em.data) == 1

    tc_payload = {
        "data": {
            "sh600519": {
                "day": [["2026-03-31", "10.0", "10.5", "10.6", "9.9", "100"]]
            }
        }
    }
    tc = TencentQuoteProvider(http_get=lambda _u, _p: (200, json.dumps(tc_payload).encode("utf-8")))
    res_tc = tc.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("600519.SH",),
            start="20260101",
            end="20261231",
        )
    )
    assert res_tc.error is None
    assert len(res_tc.data) == 1


def test_fulla_sessions_resilience(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    fulla = _load_fulla()

    # 1. batch() accepts integer trade_date
    df_int = pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": [20261225], "close": [10.0]})
    out = fulla.batch(SimpleNamespace(daily=lambda **_: df_int), "daily", "2026-12-25")
    assert len(out) == 1

    # 2. coverage() ignores conflict copies
    d = tmp_path / "stock_daily"
    d.mkdir()
    pd.DataFrame({"date": [date(2026, 12, 24)]}).to_parquet(d / "2026_12_24.parquet")
    (d / "2026_12_24 (1).parquet").write_bytes(b"corrupt")
    counts, sample = fulla.coverage(d)
    assert counts == {"2026-12-24": 1}
    assert sample.name == "2026_12_24.parquet"

    # 3. write_shard() cleans up temp file and leaves no broken target if read-back fails
    monkeypatch.setitem(fulla.MIN_ROWS, "stock_daily", 1)
    monkeypatch.setattr(pq, "read_table", lambda _p: SimpleNamespace(num_rows=999))
    with pytest.raises(ValueError, match="Read-back count mismatch"):
        fulla.write_shard(
            d,
            sample,
            "2026-12-25",
            pd.DataFrame({"date": [pd.Timestamp("2026-12-25")]}),
        )
    assert not (d / "2026_12_25.parquet").exists()
    assert list(d.glob("*.tmp")) == []

    # 4. transform("etf_hist") tolerates duplicate ts_code in fund_adj
    raw_etf = pd.DataFrame(
        {"ts_code": ["510300.SH"], "vol": [10.0], "amount": [20.0], "pct_chg": [1.0]}
    )
    dup_adj = pd.DataFrame({"ts_code": ["510300.SH", "510300.SH"], "adj_factor": [1.0, 1.05]})
    etf_out = fulla.transform("etf_hist", raw_etf, "2026-12-25", lambda _api, _day: dup_adj)
    assert etf_out["adj_factor"].iloc[0] == pytest.approx(1.05)


def test_storage_get_trading_calendar_count_zero():
    df = pd.DataFrame(
        {"date": pd.date_range("2026-12-21", periods=3), "is_trading_day": ["1", "1", "1"]}
    )
    source = SimpleNamespace(_manager=SimpleNamespace(read=lambda _t: df))
    assert len(StorageDataSource.get_trading_calendar(source, count=0)) == 0
    assert len(StorageDataSource.get_trading_calendar(source, count=2)) == 2


def test_etf_index_nav_free_providers_validate_symbols_and_compact_dates():
    called = False

    def fail_if_called(*_args, **_kwargs):
        nonlocal called
        called = True
        raise AssertionError("HTTP should not be invoked for invalid symbol")

    for prov, ds in (
        (TencentQuoteProvider(http_get=fail_if_called), "etf_hist"),
        (TencentQuoteProvider(http_get=fail_if_called), "index_daily"),
        (EastMoneyMarketProvider(http_get=fail_if_called), "etf_hist"),
        (EastMoneyMarketProvider(http_get=fail_if_called), "index_daily"),
        (EastMoneyMarketProvider(http_get=fail_if_called), "fund_nav"),
    ):
        for bad in ("", "   ", "../../etc/passwd", ".SH"):
            resp = prov.fetch(ProviderRequest(dataset=ds, instruments=(bad,)))
            assert resp.error is not None
            assert not called

    # Compact YYYYMMDD start/end must normalize for Tencent _fetch_etf_or_index
    tc_payload = {
        "data": {
            "sh510300": {
                "day": [["2026-03-31", "4.0", "4.1", "4.2", "3.9", "100"]]
            }
        }
    }
    tc = TencentQuoteProvider(http_get=lambda _u, _p: (200, json.dumps(tc_payload).encode("utf-8")))
    res_tc = tc.fetch(
        ProviderRequest(
            dataset="etf_hist",
            instruments=("510300.SH",),
            start="20260101",
            end="20261231",
            parameters={"adjust": "none"},
        )
    )
    assert res_tc.error is None
    assert len(res_tc.data) == 1

    # Compact YYYYMMDD start/end must normalize to YYYY-MM-DD for EastMoney fund_nav
    captured: list[dict] = []

    def nav_http(_url, params):
        captured.append(dict(params or {}))
        payload = {"Data": {"LSJZList": [{"FSRQ": "2026-03-31", "DWJZ": "1.23"}]}}
        return 200, json.dumps(payload).encode("utf-8")

    em = EastMoneyMarketProvider(http_get=nav_http)
    res_em = em.fetch(
        ProviderRequest(
            dataset="fund_nav",
            instruments=("510300.SH",),
            start="20260101",
            end="20261231",
        )
    )
    assert res_em.error is None
    assert len(res_em.data) == 1
    assert captured[0]["startDate"] == "2026-01-01"
    assert captured[0]["endDate"] == "2026-12-31"
