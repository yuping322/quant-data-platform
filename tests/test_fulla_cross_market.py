from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_cross_market as feeds

DAY = date(2026, 12, 24)


def test_domestic_curve_separate_and_bounded(monkeypatch):
    row = dict.fromkeys(feeds.TENORS, 2.1)
    row.update(SOLAR_DATE="2026-12-24", EMG00001310=9.1)
    page = {"pages": 2, "data": [row]}

    def get(url, params, timeout):
        assert url.startswith("https://") and params["ps"] == 500
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"result": page})

    monkeypatch.setattr(feeds.requests, "get", get)
    frame = feeds.domestic_yields(DAY, DAY)
    assert frame.yield_cn_10y.tolist() == [2.1]
    assert all("us" not in key for key in frame)
    with pytest.raises(ValueError, match="overlapping"):
        feeds.domestic_yields(date(2025, 1, 1), DAY)
    row["EMM00166466"] = None
    with pytest.raises(ValueError, match="10Y"):
        feeds.domestic_yields(DAY, DAY)


def test_etf_without_visible_disclosure():
    raw = pd.DataFrame({"date": ["20261223", "20261224"], "fd_share": [10, 20]})
    assert feeds.etf_publication(raw, DAY, shares=True).ann_date.isna().all()
    nav = raw.assign(ann_date=["20261224", "20261225"], unit_nav=1)
    assert feeds.etf_publication(nav, DAY).unit_nav.tolist() == [1]
    with pytest.raises(ValueError, match="disclosure"):
        feeds.etf_publication(nav.assign(ann_date="20261222"), DAY)


def test_etf_replay_and_conservative_undated_shares(tmp_path):
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    (tmp_path / "daily/etf_hist").mkdir(parents=True)
    pd.DataFrame({"date": [DAY], "etf_code": ["A"], "close": [1.1]}).to_parquet(
        tmp_path / "daily/etf_hist/a.parquet"
    )

    def query(api, **params):
        if api == "fund_nav":
            return pd.DataFrame(
                {
                    "nav_date": [params["nav_date"]],
                    "ts_code": ["A"],
                    "ann_date": ["20261224"],
                    "unit_nav": [1.0],
                }
            )
        return pd.DataFrame(
            {
                "trade_date": params["trade_date"],
                "ts_code": ["510300.SH", "000001.OF"],
                "fd_share": [100, 500],
            }
        )

    client = SimpleNamespace(call=query)
    names = ["etf_nav_premium", "etf_share_flow"]
    premium, shares = feeds.backfill_external(tmp_path, client, DAY, DAY, DAY, names)
    assert shares["status"] == "ok" and shares["added_rows"] == shares["observation_only"] == 1
    assert shares["excluded_off_exchange"] == 1
    rows = pd.read_parquet(tmp_path / shares["table_path"])
    assert rows.etf_code.tolist() == ["510300.SH"]
    assert rows.ann_date.isna().all() and rows.available_at.item() == date(2026, 12, 25)
    replay = feeds.backfill_external(tmp_path, client, DAY, DAY, date(2026, 12, 26), names)
    assert replay[1]["added_rows"] == 0
    assert premium["added_rows"] == 1
    assert feeds.backfill_external(tmp_path, client, DAY, DAY, DAY, names)[0]["added_rows"] == 0


def test_invalid_nav_does_not_hide_independent_share_diagnostics(tmp_path, monkeypatch):
    from scripts.fulla_supplement import Refresh

    def sample(self, name):
        if name == "etf_share_flow":
            return pd.DataFrame({"date": [pd.Timestamp(DAY)], "ann_date": [pd.NaT]}), "fund_share"
        raise feeds.InvalidNAV(3)

    monkeypatch.setattr(Refresh, "etf", sample)
    nav, shares = feeds.backfill_external(
        tmp_path, SimpleNamespace(call=lambda: None), DAY, DAY, DAY, ["etf_share_flow", "fund_nav"]
    )[::-1]
    assert nav["status"] == "invalid_nav" and nav["invalid_nav"] == 3
    assert shares["status"] == "missing_publication"
    assert nav["added_rows"] == shares["added_rows"] == 0
