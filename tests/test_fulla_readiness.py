from datetime import date, datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_readiness as check

DAY = date(2026, 12, 30)


def test_probe_continues_after_late_feed_and_redacts_errors(monkeypatch, capsys):
    calls = {}

    def fetch(pro, api, day, **kwargs):
        calls[api] = day
        if api in {"sw_daily", "moneyflow_hsgt"}:
            raise check.EmptyBatch("sensitive")
        if api == "cb_daily":
            raise RuntimeError("sensitive")
        if api == "index_daily":
            return pd.DataFrame({"ts_code": [kwargs["ts_code"]]})
        return pd.DataFrame({"n": range(6000)})

    monkeypatch.setattr(check, "batch", fetch)
    cal = pd.DataFrame({"cal_date": ["20261230"], "is_open": [1], "pretrade_date": ["20261229"]})
    pro = SimpleNamespace(trade_cal=lambda **kwargs: cal)
    with pytest.raises(ValueError, match="not closed"):
        check.probe(pro, DAY, datetime(2026, 12, 30, 15, 59))
    report = check.probe(pro, DAY, datetime(2026, 12, 30, 16))
    assert report["industry_daily"] == ("empty", 0)
    assert report["north_money"] == ("no_connect_record", 0)
    assert report["convert_bond_hist"] == ("RuntimeError", 0)
    assert report["index_daily"] == ("sample", 1)
    assert calls["margin_detail"] == "2026-12-29"
    assert len(report) == len(check.APIS) == 15
    assert "sensitive" not in capsys.readouterr().out


def test_suspension_probe_compares_only_requested_day():
    from scripts.fulla_suspension_check import keys

    events = pd.DataFrame(
        {"trade_date": [20261229, 20261230], "ts_code": "000001.SZ", "suspend_type": ["S", "R"]}
    )
    assert keys(events, DAY) == {("000001.SZ", "R")}
    with pytest.raises(ValueError):
        keys(events.assign(ts_code="not a listing"), DAY)


def test_disputed_window_checks_both_sides_and_excludes_other_symbols():
    from scripts.fulla_suspension_check import disputed_window

    archive = pd.DataFrame({"date": [DAY], "symbol": ["000001.SZ"], "suspend_type": ["R"]})

    class Feed:
        def pages(self, api, *, trade_date, limit):
            return pd.DataFrame(
                {"trade_date": trade_date, "ts_code": ["000001.SZ", "000002.SZ"], "suspend_type": ["S", "R"]}
            )

    events = list(disputed_window(Feed(), archive, "000001.SZ", DAY))
    assert len(events) == 8
    assert events[0][1:] == ([], ["S"])
    assert events[-1] == (DAY, ["R"], ["S"])
