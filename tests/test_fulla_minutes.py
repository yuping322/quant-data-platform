import json
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_intraday as intraday
from scripts import fulla_optional as primary
from scripts.fulla_supplement import Refresh

END = date(2026, 12, 28)
SESSIONS = pd.bdate_range(end=END, periods=5)
DAYS = SESSIONS.strftime("%Y%m%d").tolist()
STOCK = "600000.SH"
INDEX = "000300.SH"


def bars(day, stock=False):
    morning = pd.date_range("09:31", "11:30", freq="min")
    afternoon = pd.date_range("13:01", "14:57" if stock else "14:58", freq="min")
    times = [*morning.strftime("%H:%M:%S"), *afternoon.strftime("%H:%M:%S"), "15:00:00"]
    return pd.DataFrame(
        {
            "day": [f"{day:%Y-%m-%d} {t}" for t in times],
            "open": 3,
            "high": 4,
            "low": 2,
            "close": 3,
            "volume": 100,
        }
    )


def mock_sina(monkeypatch, data):
    text = "=(" + json.dumps(data.to_dict(orient="records")) + ");"
    monkeypatch.setattr(intraday, "get", lambda *args, **kwargs: SimpleNamespace(text=text))


@pytest.mark.parametrize("stock", [True, False])
def test_sina_folded_closing_auction_and_oldest_day(monkeypatch, stock):
    data = pd.concat([bars(day, stock) for day in SESSIONS])
    mock_sina(monkeypatch, data)
    field = "symbol" if stock else "index_code"
    result = intraday.minutes(STOCK if stock else INDEX, field, DAYS)
    assert result.groupby("date").size().tolist() == [238 if stock else 239] * 4
    assert result.date.min() == SESSIONS[1].date()
    assert result.time.max() == "15:00:00"


@pytest.mark.parametrize("bad", ["missing_close", "duplicate", "intraday_gap", "nonfinite", "one_minute"])
def test_rejects_incomplete_latest_day(monkeypatch, bad):
    last = bars(END)
    if bad == "missing_close":
        last = last.iloc[:-1]
    elif bad == "duplicate":
        last = pd.concat([last, last.iloc[-1:]])
    elif bad == "intraday_gap":
        last = last.drop(index=100)
    elif bad == "nonfinite":
        last["volume"] = float("inf")
    else:
        last = last.iloc[-1:]
    mock_sina(monkeypatch, pd.concat([bars(SESSIONS[0]), last]))
    with pytest.raises(ValueError, match="no complete minute day"):
        intraday.minutes(INDEX, "index_code", DAYS)


def context(tmp_path):
    return SimpleNamespace(source=tmp_path, days=DAYS[-2:], open=SESSIONS, end=END, fallbacks={})


def tushare(code, days):
    data = pd.concat([bars(day, code == STOCK) for day in days], ignore_index=True)
    return data.rename(columns={"day": "trade_time", "volume": "vol"}).assign(ts_code=code)


def test_primary_checks_five_sessions_and_suspension(monkeypatch, tmp_path):
    ref = context(tmp_path)
    monkeypatch.setattr(primary, "universe", lambda *_: [STOCK])
    data = tushare(STOCK, SESSIONS[:-1])

    def query(endpoint, **params):
        assert params["start_date"] == f"{SESSIONS[0]:%Y-%m-%d} 09:00:00"
        return data

    ref.call = query
    with pytest.raises(ValueError, match="incomplete minute coverage"):
        primary.optional(ref, "stock_minute")
    folder = tmp_path / "event"
    folder.mkdir()
    suspended = pd.DataFrame({"symbol": [STOCK], "date": [END], "suspend_type": ["S"]})
    suspended.to_parquet(folder / "stock_suspend.parquet")
    result, origin = primary.optional(ref, "stock_minute")
    assert len(result) == 4 * 238 and origin == "stk_mins"
    coverage = result.attrs["coverage"]
    assert coverage["latest_codes"] == 0 and coverage["missing_codes"] == []
    assert coverage["suspended_by_day"] == {DAYS[-1]: [STOCK]}


def test_partial_primary_uses_fallback_and_reports_gaps(monkeypatch, tmp_path):
    ref = context(tmp_path)
    monkeypatch.setattr(intraday.time, "sleep", lambda _: None)
    primary_data = tushare(INDEX, SESSIONS).iloc[:-1]
    ref.call = lambda *_args, **_kwargs: primary_data
    monkeypatch.setattr(primary, "universe", lambda *_: [INDEX])
    monkeypatch.setattr(intraday, "universe", lambda *_: [INDEX, "000905.SH"])
    valid = pd.concat([bars(day) for day in SESSIONS], ignore_index=True)
    mock_sina(monkeypatch, valid.drop(index=300))
    result, origin = Refresh.inputs(ref, "index_minute")
    assert origin == "sina.minute" and "index_minute" in ref.fallbacks
    coverage = result.attrs["coverage"]
    assert coverage["latest_codes"] == 2 and not coverage["missing_codes"]
    assert coverage["missing_by_day"] == {d: [INDEX, "000905.SH"] for d in DAYS[:2]}


def test_empty_primary_index_is_not_silently_skipped(monkeypatch, tmp_path):
    ref = context(tmp_path)
    monkeypatch.setattr(primary, "universe", lambda *_: [INDEX, "000905.SH"])
    ref.call = lambda _, **kw: tushare(INDEX, SESSIONS) if kw["ts_code"] == INDEX else pd.DataFrame()
    with pytest.raises(ValueError, match="missing index"):
        primary.optional(ref, "index_minute")


@pytest.mark.parametrize("fault", ["malformed", "short", "intermittent"])
def test_only_incomplete_symbols_retry_without_overlapping_sessions(tmp_path, monkeypatch, fault):
    ref = context(tmp_path)
    other = "600887.SH"
    calls = []
    monkeypatch.setattr(intraday, "universe", lambda *_: [STOCK, other])
    monkeypatch.setattr(intraday.time, "sleep", lambda _: None)

    def load(code, field, sessions):
        calls.append(code)
        dates = list(SESSIONS.date)
        if code == other:
            if calls.count(other) == 1:
                if fault == "malformed":
                    raise ValueError("truncated upstream response")
                dates = dates[1:]
            elif fault == "intermittent":
                dates = dates[:1]
        return pd.DataFrame({"symbol": code, "date": dates})

    monkeypatch.setattr(intraday, "minutes", load)
    frame, _ = intraday.fallback(ref, "stock_minute")
    assert calls == [STOCK, other, other]
    assert len(frame) == 10 and not frame.duplicated(["symbol", "date"]).any()
    assert not frame.attrs["coverage"]["missing_by_day"]
