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


def test_factor_probe_cannot_pass_on_counts_alone(capsys):
    codes = ["000001.SZ", "600000.SH"]
    bars = pd.DataFrame({"ts_code": codes, "close": [12.5, 3.0]})
    factors = pd.DataFrame({"ts_code": [codes[0], "600001.SH"], "adj_factor": [1.0, 2.0]})

    def direct(ts_code, start_date, end_date):
        assert ts_code == codes[1] and start_date == end_date == "20261230"
        return pd.DataFrame({"ts_code": ts_code, "adj_factor": [1.3], "trade_date": end_date, "close": 3.0})

    def failure(**kwargs):
        raise ValueError("private message")

    pro = SimpleNamespace(adj_factor=direct, stk_factor_pro=direct, stk_factor=failure)
    assert check.check_adjustments(pro, DAY, bars, factors) == "unverified_adjustment"
    output = capsys.readouterr().out
    assert "missing 1" in output and "stk_factor_pro.valid" in output
    assert codes[1] not in output and "private message" not in output
    assert check.check_adjustments(pro, DAY, bars, factors.assign(ts_code=codes)) == "received"
    invalid = factors.assign(ts_code=codes, adj_factor=[1.0, float("inf")])
    assert check.check_adjustments(pro, DAY, bars, invalid) == "unverified_adjustment"
    assert check.check_adjustments(pro, DAY, bars, factors.assign(ts_code=codes[0])) == "invalid_keys"
