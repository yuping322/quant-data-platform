from __future__ import annotations

import pandas as pd
import pytest

from qdata import DataQuery, open_client
from qdata.catalog import Catalog
from qdata.pipelines import daily_ingest as di


class _FakePro:
    """Duck-types the subset of tushare's pro_api used by daily_ingest."""

    def __init__(self, symbols: list[str], days: list[str], *, short_day: str | None = None):
        self.symbols = symbols
        self.days = days
        self.short_day = short_day

    def trade_cal(self, exchange: str, start_date: str, end_date: str) -> pd.DataFrame:
        return pd.DataFrame({"cal_date": self.days, "is_open": [1] * len(self.days)})

    def _symbols_for(self, trade_date: str) -> list[str]:
        if trade_date == self.short_day:
            return self.symbols[:1]
        return self.symbols

    def daily(self, trade_date: str) -> pd.DataFrame:
        symbols = self._symbols_for(trade_date)
        return pd.DataFrame(
            {
                "ts_code": symbols, "trade_date": [trade_date] * len(symbols),
                "open": [10.0] * len(symbols), "high": [11.0] * len(symbols),
                "low": [9.0] * len(symbols), "close": [10.5] * len(symbols),
                "pre_close": [10.0] * len(symbols), "change": [0.5] * len(symbols),
                "pct_chg": [5.0] * len(symbols), "vol": [1000.0] * len(symbols),
                "amount": [500.0] * len(symbols),
            }
        )

    def daily_basic(self, trade_date: str) -> pd.DataFrame:
        symbols = self._symbols_for(trade_date)
        return pd.DataFrame(
            {
                "ts_code": symbols, "trade_date": [trade_date] * len(symbols),
                "close": [10.5] * len(symbols), "turnover_rate": [1.2] * len(symbols),
                "turnover_rate_f": [1.5] * len(symbols), "volume_ratio": [1.0] * len(symbols),
                "pe": [15.0] * len(symbols), "pe_ttm": [15.0] * len(symbols),
                "pb": [2.0] * len(symbols), "ps": [3.0] * len(symbols),
                "ps_ttm": [3.0] * len(symbols), "dv_ratio": [0.5] * len(symbols),
                "dv_ttm": [0.6] * len(symbols), "total_share": [1000.0] * len(symbols),
                "float_share": [800.0] * len(symbols), "free_share": [400.0] * len(symbols),
                "total_mv": [10500.0] * len(symbols), "circ_mv": [8400.0] * len(symbols),
            }
        )

    def adj_factor(self, trade_date: str) -> pd.DataFrame:
        symbols = self._symbols_for(trade_date)
        return pd.DataFrame(
            {
                "ts_code": symbols, "trade_date": [trade_date] * len(symbols),
                "adj_factor": [1.0] * len(symbols),
            }
        )


def _symbols(n: int) -> list[str]:
    return [f"{600000 + i}.SH" for i in range(n)]


def test_fetch_and_normalize_stock_daily():
    pro = _FakePro(_symbols(3), ["20250901"])
    frame = di.fetch_stock_daily(pro, "20250901")
    assert list(frame.columns) == di.STOCK_DAILY_COLUMNS
    assert frame["date"].iloc[0] == "2025-09-01"
    assert frame["volume"].iloc[0] == 100_000.0  # 1000 手 -> 股
    assert frame["amount"].iloc[0] == 500_000.0  # 500 千元 -> 元
    assert frame["amplitude"].iloc[0] == pytest.approx((11.0 - 9.0) / 10.0 * 100)
    assert frame["adjust"].iloc[0] == "none"


def test_merge_turnover_backfills_from_daily_basic():
    pro = _FakePro(_symbols(2), ["20250901"])
    stock_daily = di.fetch_stock_daily(pro, "20250901")
    daily_basic = di.fetch_daily_basic(pro, "20250901")
    merged = di._merge_turnover(stock_daily, daily_basic)
    assert (merged["turnover_rate"] == 1.2).all()


def test_coverage_check_rejects_short_day_and_duplicates():
    ok = pd.DataFrame({"symbol": ["A", "B"], "date": ["2025-01-01", "2025-01-01"]})
    with pytest.raises(ValueError, match="only 2 rows"):
        di._coverage_check("stock_daily", ok, "20250101", min_rows=10)

    dupes = pd.DataFrame({"symbol": ["A", "A"], "date": ["2025-01-01", "2025-01-01"]})
    with pytest.raises(ValueError, match="duplicate"):
        di._coverage_check("stock_daily", dupes, "20250101", min_rows=1)


def test_run_commits_snapshot_readable_via_client(tmp_path, monkeypatch):
    days = ["20250901", "20250902", "20250903"]
    fake_pro = _FakePro(_symbols(5), days)
    monkeypatch.setattr(di, "_connect", lambda token=None: fake_pro)

    result = di.run(str(tmp_path), "2025-09-01", "2025-09-03", min_rows=1)

    assert result["trading_days"] == 3
    catalog = Catalog(tmp_path)
    assert catalog.current_snapshot() == result["snapshot_id"]

    client = open_client(tmp_path)
    res = client.query(DataQuery(dataset="stock_daily"))
    assert len(res.data) == 3 * 5
    panels = client.panel("stock_daily", ("close",))
    assert panels["close"].shape == (3, 5)

    cal = client.query(DataQuery(dataset="trading_calendar"))
    assert len(cal.data) == 3


def test_run_aborts_before_commit_when_a_day_is_short(tmp_path, monkeypatch):
    days = ["20250901", "20250902"]
    fake_pro = _FakePro(_symbols(5), days, short_day="20250902")
    monkeypatch.setattr(di, "_connect", lambda token=None: fake_pro)

    with pytest.raises(ValueError, match="only 1 rows"):
        di.run(str(tmp_path), "2025-09-01", "2025-09-02", min_rows=5)

    catalog = Catalog(tmp_path)
    assert catalog.current_snapshot() is None
