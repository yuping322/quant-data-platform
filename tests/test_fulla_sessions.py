import importlib.util
import sys
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

spec = importlib.util.spec_from_file_location(
    "fulla", Path(__file__).parents[1] / "scripts/fulla_sessions.py"
)
fulla = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fulla)


def test_calendar_excludes_holidays_and_weekends(tmp_path):
    df = pd.DataFrame(
        {"date": pd.date_range("2026-12-18", periods=6), "is_trading_day": ["1", "1", "0", "0", "1", "1"]}
    )
    (tmp_path / "meta").mkdir()
    df.to_parquet(tmp_path / "meta/trading_calendar.parquet")
    assert fulla.sessions(tmp_path, date(2026, 12, 22), None) == ["2026-12-18", "2026-12-22"]
    with pytest.raises(ValueError):
        fulla.sessions(tmp_path, date(2026, 12, 22), "2026-12-19")
    with pytest.raises(ValueError):
        fulla.sessions(tmp_path, date(2027, 1, 5), None)


def test_empty_batch_is_bounded(monkeypatch):
    calls = []
    monkeypatch.setattr(fulla.time, "sleep", lambda _: None)

    def daily(**kwargs):
        calls.append(kwargs)
        return pd.DataFrame()

    with pytest.raises(ValueError, match="empty"):
        fulla.batch(SimpleNamespace(daily=daily), "daily", "2026-12-21")
    assert calls == [{"trade_date": "20261221"}] * 3


def test_fetch_continues_after_full_pages():
    calls = []

    def daily(trade_date, offset=0, limit=5000):
        calls.append((offset, limit))
        codes = range(offset, min(6002, offset + limit))
        return pd.DataFrame({"trade_date": trade_date, "ts_code": codes})

    frame = fulla.batch(SimpleNamespace(daily=daily), "daily", "2026-12-21")
    assert calls == [(0, 5000), (5000, 1000), (6000, 1000)]
    assert list(frame.ts_code) == list(range(6002))


@pytest.mark.parametrize("bad_page", ["repeated", "wrong_date", "none", "wrong_columns"])
def test_bad_pagination_never_returns_first_page(monkeypatch, bad_page):
    monkeypatch.setattr(fulla.time, "sleep", lambda _: None)

    def daily(trade_date, offset=0, **kwargs):
        if offset and bad_page == "none":
            return None
        if offset and bad_page == "wrong_date":
            return pd.DataFrame({"trade_date": ["20261222"], "ts_code": [1001]})
        if offset and bad_page == "wrong_columns":
            return pd.DataFrame({"trade_date": [trade_date], "different": [1001]})
        return pd.DataFrame({"trade_date": trade_date, "ts_code": range(1000)})

    with pytest.raises(ValueError, match="daily"):
        fulla.batch(SimpleNamespace(daily=daily), "daily", "2026-12-21")


@pytest.fixture
def frozen_runner(monkeypatch, tmp_path):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2027, 1, 5, 19, tzinfo=tz)

    pro = SimpleNamespace()
    monkeypatch.setattr(fulla, "datetime", Clock)
    monkeypatch.setattr(fulla, "APIS", {})
    monkeypatch.setenv("TUSHARE_TOKEN", "fake")
    monkeypatch.setitem(sys.modules, "tushare", SimpleNamespace(pro_api=lambda *args, **kwargs: pro))
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [date(2026, 12, 31)], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    return pro


def test_expired_calendar_bootstraps_before_session_selection(tmp_path, frozen_runner):
    calls = []
    old = tmp_path / "meta/trading_calendar.parquet"
    before = old.read_bytes()

    def trade_cal(**kwargs):
        calls.append(kwargs)
        return pd.DataFrame(
            {
                "cal_date": ["20270105", "20270104", "20270103", "20270102", "20270101"],
                "is_open": [1, 1, 0, 0, 0],
            }
        )

    frozen_runner.trade_cal = trade_cal
    result = fulla.update(tmp_path, "daily", None, 5)
    assert result["through"] == "2027-01-05" and result["calendar_extension"]["added"] == 5
    assert old.read_bytes() == before
    assert fulla.sessions(tmp_path, date(2027, 1, 5), None) == ["2026-12-31", "2027-01-04", "2027-01-05"]
    assert "calendar_extension" not in fulla.update(tmp_path, "daily", None, 5)
    assert len(calls) == 1 and calls[0]["start_date"] == "20270101"


@pytest.mark.parametrize("dates", [["20270101"], ["20270101", "20270105"]])
def test_incomplete_new_calendar_fails_closed(tmp_path, frozen_runner, dates):
    frozen_runner.trade_cal = lambda **kwargs: pd.DataFrame({"cal_date": dates, "is_open": 1})
    with pytest.raises(ValueError, match=r"[Cc]alendar"):
        fulla.update(tmp_path, "daily", None, 5)
    assert not (tmp_path / "meta/trading_calendar").exists()


def test_catch_up_skipped_session_and_cap_replay(tmp_path, monkeypatch, frozen_runner):
    dates = pd.bdate_range("2026-12-23", "2026-12-31")
    pd.DataFrame({"date": dates, "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    monkeypatch.setattr(fulla, "APIS", {"adj_factor": "adj_factor"})
    monkeypatch.setitem(fulla.MIN_ROWS, "adj_factor", 1)
    directory = tmp_path / "daily/adj_factor"
    directory.mkdir(parents=True)
    pd.DataFrame({"date": dates.delete([1, 3]), "symbol": "A", "adj_factor": 1.0}).to_parquet(
        directory / "2026_12.parquet"
    )
    calls = []

    def adj_factor(trade_date):
        calls.append(trade_date)
        return pd.DataFrame({"trade_date": [trade_date], "ts_code": ["A"], "adj_factor": [1.0]})

    frozen_runner.adj_factor = adj_factor
    for mode in ["daily", "daily", "weekly"]:
        feed = fulla.update(tmp_path, mode, None, 5, as_of=date(2026, 12, 31))
        assert feed["through"] == "2026-12-31"
        if mode == "daily":
            assert calls == ["20261228"]
    assert calls == ["20261228", "20261224"]
    assert set(fulla.coverage(directory)[0]) == set(dates.strftime("%Y-%m-%d"))


def test_append_preserves_schema_and_history(tmp_path, monkeypatch):
    directory = tmp_path / "stock_daily"
    directory.mkdir()
    old = directory / "2026_12.parquet"
    df = pd.DataFrame(
        {
            "date": [date(2026, 12, 18)],
            "symbol": ["000001.SZ"],
            "adjust": ["none"],
            "amount": [1.0],
            "volume": [100.0],
            "amplitude": [5.0],
        }
    )
    df.to_parquet(old, index=False)
    before = old.read_bytes()
    raw = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "amount": [2.0],
            "vol": [3.0],
            "high": [10.5],
            "low": [10.0],
            "pre_close": [10.0],
        }
    )
    d = "2026-12-21"
    frame = fulla.transform("stock_daily", raw, d, None)
    with pytest.raises(ValueError, match="incomplete"):
        fulla.write_shard(directory, old, d, frame)
    monkeypatch.setitem(fulla.MIN_ROWS, "stock_daily", 1)
    fulla.write_shard(directory, old, d, frame)
    with pytest.raises(ValueError, match="replace"):
        fulla.write_shard(directory, old, d, frame)
    counts, new = fulla.coverage(directory)
    assert counts == {"2026-12-18": 1, d: 1}
    assert old.read_bytes() == before
    row = pd.read_parquet(new).iloc[0]
    assert (row.adjust, row.amount, row.volume, row.amplitude) == ("none", 2000, 300, 5)


@pytest.mark.parametrize("case", ["delayed", "permanent", "switching", "bad", "duplicate"])
def test_factor_cross_section_retry_uses_only_a_complete_observation(case, monkeypatch):
    calls = []
    waits = []
    bars = pd.DataFrame({"ts_code": ["A", "B"]})
    report = {}

    def request(*, trade_date):
        calls.append(trade_date)
        codes = ["A", "C"]
        value = 2.0
        if case == "delayed" and len(calls) == 2:
            codes, value = ["A", "B"], 2.5
        if case == "switching" and len(calls) % 2 == 0:
            codes = ["B", "C"]
        if case == "bad":
            codes, value = ["A", "B"], float("inf")
        if case == "duplicate":
            codes = ["B", "B"]
        return pd.DataFrame({"ts_code": codes, "trade_date": trade_date, "adj_factor": [value, 1.3]})

    pro = SimpleNamespace(adj_factor=request)
    monkeypatch.setattr(fulla.time, "sleep", waits.append)
    if case == "delayed":
        got = fulla._validated_factors(pro, "2026-12-31", bars, retry=True, report=report)
        assert calls == ["20261231"] * 2 and waits == [30]
        assert got.adj_factor.tolist() == [2.5, 1.3]
        assert report["adjustment_rechecks"]["2026-12-31"] == {"attempts": 2, "rows": 2, "covered": 2}
    else:
        with pytest.raises(ValueError, match="adjustment"):
            fulla._validated_factors(pro, "2026-12-31", bars, retry=True, report=report)
        assert len(calls) == (1 if case == "duplicate" else 4)
        assert not report


def test_daily_writer_persists_exactly_the_verified_response(tmp_path, frozen_runner, monkeypatch):
    codes = ["A", "B"]
    monkeypatch.setattr(fulla, "APIS", {"stock_daily": "daily", "adj_factor": "adj_factor"})
    monkeypatch.setattr(fulla, "MIN_ROWS", {"stock_daily": 1, "adj_factor": 1})
    monkeypatch.setattr(fulla.time, "sleep", lambda s: None)
    for name in fulla.APIS:
        folder = tmp_path / "daily" / name
        folder.mkdir(parents=True)
        pd.DataFrame(
            {"date": [date(2026, 12, 30)], "symbol": ["A"], "adj_factor": [1.0]}
        ).to_parquet(folder / "base.parquet", index=False)
    frozen_runner.daily = lambda trade_date: pd.DataFrame(
        {"ts_code": codes, "trade_date": trade_date, "vol": 5, "amount": 10, "close": 10,
         "high": 11, "low": 9, "pre_close": 10}
    )
    frozen_runner.daily_basic = lambda trade_date: pd.DataFrame(
        {"ts_code": codes, "trade_date": trade_date, "turnover_rate": 1.0}
    )
    replies = iter([["A", "C"], codes])

    def factors(trade_date):
        return pd.DataFrame({"trade_date": trade_date, "ts_code": next(replies), "adj_factor": [2.2, 3.3]})

    frozen_runner.adj_factor = factors
    report = fulla.update(tmp_path, "daily", None, 5, as_of=date(2026, 12, 31))
    assert report["adjustment_rechecks"]["2026-12-31"]["attempts"] == 2
    got = pd.read_parquet(tmp_path / "daily/adj_factor/2026_12_31.parquet")
    assert got.symbol.tolist() == codes and got.adj_factor.tolist() == [2.2, 3.3]
