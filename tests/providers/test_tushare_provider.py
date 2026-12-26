"""Tests for the native zero-legacy TushareProvider."""

from __future__ import annotations

import subprocess
import sys

import pandas as pd
import pytest

from qdata.providers import ProviderRequest, TushareProvider


class _FakeProApi:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []
        self._fail_once: set[str] = set()

    def daily(self, **kwargs):
        self.calls.append(("daily", kwargs))
        if "daily" in self._fail_once:
            self._fail_once.remove("daily")
            raise RuntimeError("transient network error")
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "600519.SH"],
                "trade_date": ["20261224", "20261224"],
                "open": [11.0, 1500.0],
                "high": [11.5, 1520.0],
                "low": [10.9, 1490.0],
                "close": [11.2, 1510.0],
                "pre_close": [11.0, 1500.0],
                "change": [0.2, 10.0],
                "pct_chg": [1.82, 0.67],
                "vol": [100_000.0, 20_000.0],  # 手
                "amount": [112_000.0, 3_020_000.0],  # 千元
            }
        )

    def daily_basic(self, **kwargs):
        self.calls.append(("daily_basic", kwargs))
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": ["20261224"],
                "pe": [5.5],
                "pe_ttm": [5.2],
                "pb": [0.55],
                "ps": [1.2],
                "total_mv": [21_700_000.0],  # 万元
                "circ_mv": [21_600_000.0],  # 万元
                "total_share": [1_940_000.0],  # 万股
                "float_share": [1_930_000.0],  # 万股
                "turnover_rate": [1.25],  # %
            }
        )

    def trade_cal(self, **kwargs):
        self.calls.append(("trade_cal", kwargs))
        return pd.DataFrame(
            {
                "cal_date": ["20261224", "20261225"],
                "is_open": [1, 1],
            }
        )

    def income_vip(self, **kwargs):
        self.calls.append(("income_vip", kwargs))
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "end_date": ["20260930"],
                "ann_date": ["20261025"],
                "f_ann_date": ["20261028"],
                "report_type": ["1"],
                "revenue": [1e10],
                "total_revenue": [1e10],
                "n_income": [2e9],
            }
        )


def test_importing_tushare_provider_does_not_import_sdk():
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from qdata.providers import TushareProvider; "
            "print('SDK:' + str('tushare' in sys.modules))",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "SDK:False" in out.stdout


def test_stock_daily_unit_conversion_and_retry():
    fake = _FakeProApi()
    fake._fail_once.add("daily")
    sleeps: list[float] = []
    prov = TushareProvider(pro_api=fake, max_retries=2, sleep_fn=sleeps.append)
    resp = prov.fetch(ProviderRequest(dataset="stock_daily", start="2026-12-24", end="2026-12-24"))
    assert resp.error is None
    df = resp.data
    assert len(df) == 2
    assert df.loc[0, "symbol"] == "000001.SZ"
    assert df.loc[0, "date"] == "2026-12-24"
    assert df.loc[0, "volume"] == pytest.approx(10_000_000.0)  # 手 -> 股
    assert df.loc[0, "amount"] == pytest.approx(112_000_000.0)  # 千元 -> 元
    assert df.loc[0, "adjust"] == "none"
    assert sleeps == [1.0]


def test_stock_valuation_units_and_pub_date():
    prov = TushareProvider(pro_api=_FakeProApi())
    resp = prov.fetch(ProviderRequest(dataset="stock_valuation", start="2026-12-24", end="2026-12-24"))
    df = resp.data
    assert df.loc[0, "market_cap"] == pytest.approx(2.17e11)
    assert df.loc[0, "total_shares"] == pytest.approx(1.94e10)
    assert df.loc[0, "turnover_ratio"] == pytest.approx(0.0125)
    assert df.loc[0, "pub_date"] == "2026-12-24"


def test_financial_income_strict_pit_pub_date():
    prov = TushareProvider(pro_api=_FakeProApi())
    resp = prov.fetch(ProviderRequest(dataset="financial_income", start="2026-10-28", end="2026-10-28"))
    df = resp.data
    assert df.loc[0, "report_date"] == "2026-09-30"
    assert df.loc[0, "pub_date"] == "2026-10-28"  # prefers f_ann_date over ann_date and end_date


def test_trade_cal_normalization():
    prov = TushareProvider(pro_api=_FakeProApi())
    resp = prov.fetch(ProviderRequest(dataset="trading_calendar", start="2026-12-25", end="2026-12-25"))
    df = resp.data
    assert df["date"].tolist() == ["2026-12-24", "2026-12-25"]
    assert df["is_trading_day"].tolist() == [True, True]
    assert df["fetch_date"].tolist() == ["2026-12-25", "2026-12-25"]
