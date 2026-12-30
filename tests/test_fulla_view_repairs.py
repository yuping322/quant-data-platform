"""Bounded view rebuild, sealed daily rows and source-specific option retries."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_coverage import append, read
from scripts.fulla_news_views import _industries, _with_history
from scripts.fulla_panels import _recover_options
from scripts.fulla_views import option_stats, rebuild_view, statement_view

DAY = date(2025, 4, 1)
PERIOD = date(2025, 3, 31)
LATER = date(2025, 4, 2)


def test_derived_financial_rebuild_preserves_the_observed_revision_and_dates(tmp_path):
    frame = pd.DataFrame(
        {
            "symbol": "a",
            "report_date": [PERIOD, PERIOD, PERIOD, DAY],
            "pub_date": [DAY, LATER, PERIOD, PERIOD],
            "or_yoy": [4, 5, 3, 0],
            "netprofit_yoy": [5, 8, 1, 0],
            "assets_turnover": [7, 8, 9, 0],
        }
    )
    append(tmp_path, "fina_indicator", frame, "test")
    old = pd.DataFrame({"symbol": ["a"], "report_date": PERIOD, "pub_date": DAY, "operating_revenue_yoy": 42})
    append(tmp_path, "finance_indicators", old, "test")
    report = rebuild_view(tmp_path, "finance_indicators", PERIOD, PERIOD, LATER)
    assert report["filled_values"] == 2 and report["added_rows"] == 2
    assert rebuild_view(tmp_path, "finance_indicators", PERIOD, PERIOD, LATER)["added_rows"] == 0
    saved = read(tmp_path, "finance_indicators").sort_values("pub_date")
    assert list(saved.operating_revenue_yoy) == [3, 42, 5]
    assert list(saved.net_profit_yoy) == [1, 5, 8]
    assert list(saved.total_asset_turnover) == [9, 7, 8]


def test_goodwill_has_no_proxy_impairment_and_keeps_revisions(tmp_path):
    data = pd.DataFrame(
        {
            "symbol": "a",
            "report_type": "1",
            "report_date": PERIOD,
            "pub_date": [DAY, LATER],
            "goodwill": [4, 5],
            "asset_impairment_loss": [99, 98],
            "goodwill_impairment": [None, 10],
            "long_term_debt": [4, 7],
        }
    )
    path = tmp_path / "quarterly/financial_balance.parquet"
    path.parent.mkdir()
    data.to_parquet(path)
    report = statement_view(tmp_path, "goodwill", LATER)
    assert len(report) == 2 and report.goodwill_impairment.dropna().tolist() == [10]
    assert statement_view(tmp_path, "balance_detailed", DAY).long_term_loan.tolist() == [4]


def test_sentiment_history_is_causal_and_ties_are_stable(tmp_path):
    days = pd.date_range(end=PERIOD, periods=20)
    history = pd.DataFrame({"symbol": "a", "date": days, "sentiment_mean": [-1, 1] * 10})
    append(tmp_path, "news_sentiment_daily", history, "test")
    incoming = pd.DataFrame(
        {"symbol": ["b", "a", "a"], "date": [DAY, DAY, LATER], "sentiment_mean": [1, 1, 0], "news_volume": 1}
    )
    with_z = _with_history(tmp_path, incoming)
    assert with_z.sentiment_zscore.iloc[1] == pytest.approx((19 / 20) ** 0.5)
    assert pd.isna(with_z.sentiment_zscore.iloc[0])
    append(
        tmp_path,
        "industry",
        pd.DataFrame({"symbol": ["a", "b"], "industry_l1": "X", "fetch_date": DAY}),
        "test",
    )
    groups = _industries(tmp_path, with_z)
    assert groups.sentiment_zscore_mean.iloc[0] == with_z.sentiment_zscore.iloc[1]
    assert groups.top_stocks.iloc[0].startswith('[{"symbol":"a"')


def test_rebuild_pcr_checks_raw_session_and_conserves_bars(tmp_path):
    (tmp_path / "daily").mkdir()
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [DAY], "symbol": ["A"]}).to_parquet(tmp_path / "daily/stock_daily.parquet")
    pd.DataFrame({"date": [DAY], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    info = pd.DataFrame(
        {
            "name": "300ETF",
            "exchange": "SSE",
            "ts_code": ["C", "P"],
            "call_put": ["C", "P"],
            "list_date": PERIOD,
            "maturity_date": LATER,
            "fetch_date": LATER,
        }
    )
    bars = pd.DataFrame(
        {
            "ts_code": ["C", "P"],
            "date": DAY,
            "volume": [10, 20],
            "amount": 1,
            "open_interest": 2,
            "exchange": [None, "SSE"],
        }
    )
    append(tmp_path, "option_list", info, "test")
    append(tmp_path, "option_daily", bars, "test")
    append(
        tmp_path,
        "option_stats",
        pd.DataFrame({"underlying_code": ["510300.SH"], "date": DAY, "pcr_volume": 0.3}),
        "test",
    )
    sealed = option_stats(tmp_path, DAY, DAY)
    assert sealed.empty and sealed.attrs["sealed_rows"] == 1
    report = rebuild_view(tmp_path, "option_stats_rebuild", DAY, DAY, LATER)
    assert report["recomputed_keys"] == 1
    assert read(tmp_path, "option_stats").pcr_volume.item() == 2
    append(tmp_path, "option_list", info.iloc[:1].assign(ts_code="missing"), "test")
    with pytest.raises(ValueError, match="Incomplete options"):
        rebuild_view(tmp_path, "option_stats_rebuild", DAY, DAY, LATER)
    assert read(tmp_path, "option_stats").pcr_volume.item() == 2


def test_missing_contract_day_retry_without_venue_filter():
    master = pd.DataFrame(
        {"ts_code": ["1001.SH"], "exchange": "SSE", "list_date": PERIOD, "maturity_date": LATER}
    )
    bars = pd.DataFrame({"ts_code": ["other"], "date": ["20250401"], "volume": 1})

    def pages(api, **kwargs):
        if "exchange" in kwargs:
            return pd.DataFrame()
        assert kwargs["ts_code"] == "1001.SH" and kwargs["trade_date"] == "20250401"
        return pd.DataFrame({"ts_code": ["1001.SH"], "trade_date": ["20250401"], "vol": 12})

    data, count = _recover_options(SimpleNamespace(pages=pages), master, bars, {str(DAY): 1})
    assert count == 1 and data.volume.tolist() == [1, 12]


@pytest.mark.parametrize("bad", [False, True])
def test_market_day_recovery_requires_exact_venue_and_unique_quotes(bad):
    from scripts.fulla_views import aggregate_options

    codes = ["10000001.SH", "10000002.SH", "10000003.SH"]
    master = pd.DataFrame(
        {
            "ts_code": codes,
            "exchange": "SSE",
            "list_date": 20250331,
            "maturity_date": 20250528,
            "name": "300ETF",
            "call_put": ["C", "C", "P"],
        }
    )
    bars = pd.DataFrame(
        {"ts_code": codes[:1], "date": 20250401, "volume": 1, "amount": 5, "open_interest": 2}
    )
    coverage = aggregate_options(master, bars).attrs["coverage"]
    assert coverage["absent_codes"] == codes[1:]
    calls = []

    def pages(api, **kwargs):
        if "ts_code" in kwargs:
            return pd.DataFrame()
        calls.append(kwargs["trade_date"])
        return pd.DataFrame(
            {
                "ts_code": codes,
                "trade_date": "20250401",
                "exchange": "SZSE" if bad else "SSE",
                "vol": 3,
                "oi": 1,
                "amount": 12,
            }
        )

    if bad:
        with pytest.raises(ValueError, match="Unexpected option contract day response"):
            _recover_options(SimpleNamespace(pages=pages), master, bars, coverage["absent_bars_by_day"])
        return
    data, count = _recover_options(SimpleNamespace(pages=pages), master, bars, coverage["absent_bars_by_day"])
    assert count == 2 and calls == ["20250401"] and data.volume.tolist() == [1, 3, 3]
    assert aggregate_options(master, data).total_volume.item() == 7


def test_iv_rebuild_uses_verified_market_data_and_keeps_star_50_separate(tmp_path):
    from scripts.fulla_supplement import Refresh

    (tmp_path / "daily").mkdir()
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [DAY], "symbol": ["A"]}).to_parquet(tmp_path / "daily/stock_daily.parquet")
    pd.DataFrame({"date": [DAY], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    ids = ["STAR1", "STAR2", "C", "P"]
    for observed in (PERIOD, DAY):
        append(
            tmp_path,
            "option_list",
            pd.DataFrame(
                {
                    "ts_code": ids,
                    "name": ["科创50ETF"] * 2 + ["50ETF"] * 2,
                    "underlying": ["OP588080"] * 2 + ["OP510050"] * 2,
                    "exchange": "SSE",
                    "call_put": ["C", "P"] * 2,
                    "exercise_price": 3.0,
                    "list_date": PERIOD,
                    "maturity_date": date(2025, 5, 28),
                    "fetch_date": observed,
                }
            ),
            "test",
        )
    append(
        tmp_path,
        "option_daily",
        pd.DataFrame(
            {
                "ts_code": ids,
                "date": DAY,
                "close": [0.12, 0.13, 0.22, 0.21],
                "volume": [1, 2, 3, 4],
                "amount": 3,
                "open_interest": 4,
            }
        ),
        "test",
    )
    feed = Refresh(tmp_path, DAY, DAY, 0, lambda *args, **kwargs: pytest.fail("unexpected network fetch"))
    surface, _ = feed.inputs("etf_option_iv_surface")
    assert set(surface.underlying_code) == {"510050.SH", "588080.SH"}
    assert surface.n_contracts.sum() == 4 and surface.total_vol.sum() == 10
    assert surface.atm_iv.gt(0).all()
    assert rebuild_view(tmp_path, "option_iv_rebuild", DAY, DAY, DAY)["added_rows"] == 2
    assert feed.inputs("etf_option_iv_surface")[0].empty
    assert rebuild_view(tmp_path, "option_iv_rebuild", DAY, DAY, DAY)["recomputed_keys"] == 2
    append(tmp_path, "option_list", read(tmp_path, "option_list").iloc[:1].assign(ts_code="missing"), "test")
    with pytest.raises(ValueError, match="Incomplete options"):
        rebuild_view(tmp_path, "option_iv_rebuild", DAY, DAY, DAY)


def test_adjusted_strike_cannot_leak_to_an_earlier_option_quote():
    from qdata.providers.tushare_etf import TushareETFProvider

    terms = pd.DataFrame(
        {
            "ts_code": ["C", "P"],
            "exchange": "SSE",
            "name": "300ETF",
            "call_put": ["C", "P"],
            "exercise_price": 3.0,
            "maturity_date": date(2025, 5, 28),
            "fetch_date": DAY,
        }
    )
    bars = pd.DataFrame({"ts_code": ["C", "P"], "trade_date": DAY, "close": [0.1, 0.12], "oi": 1, "vol": 3})
    revised = pd.concat([terms, terms.assign(fetch_date=LATER, exercise_price=2.7)])
    surface = TushareETFProvider.option_surface_from_bars
    bars["ts_code"] = bars.ts_code.astype("string[pyarrow]")
    revised["ts_code"] = revised.ts_code.astype("string[python]")
    pd.testing.assert_frame_equal(surface(terms, bars), surface(revised, bars))
    with pytest.raises(ValueError, match="Unresolved"):
        surface(revised, bars.assign(trade_date=PERIOD))
    with pytest.raises(ValueError, match="Conflicting option terms"):
        surface(revised.assign(fetch_date=DAY), bars)


def test_szse_early_delisting_changes_only_the_verified_contract_interval():
    from scripts.fulla_option_events import active_terms
    from scripts.fulla_views import aggregate_options

    master = pd.DataFrame(
        {
            "ts_code": ["90005271.SZ", "90005272.SZ", "90005273.SZ"],
            "exchange": "SZSE",
            "list_date": 20250327,
            "maturity_date": 20250528,
            "call_put": "C",
            "name": "300ETF",
            "underlying": "OP159919.SZ",
        }
    )
    old = master.copy()
    active = active_terms(master)
    assert active.expiry.dt.strftime("%Y%m%d").tolist() == ["20250330", "20250330", "20250528"]
    pd.testing.assert_frame_equal(old, master)
    bars = pd.DataFrame(
        {"ts_code": ["90005273.SZ"], "date": 20250331, "open_interest": 3, "amount": 1, "volume": 3}
    )
    assert aggregate_options(master, bars).contract_count.item() == 1
    assert aggregate_options(master, bars.assign(date=20250328)).attrs["coverage"]["absent_contracts"] == 2
    assert (
        aggregate_options(master, bars.assign(ts_code="90005272.SZ")).attrs["coverage"]["unmatched_rows"] == 1
    )
    with pytest.raises(ValueError, match="underlying"):
        active_terms(master.assign(underlying="159922.SZ"))


def test_szse_session_verification_rejects_omissions_and_turnover_changes():
    from scripts.fulla_option_events import SZSE_SESSION_DIGESTS, verify_exchange_totals

    day = "2025-03-31"
    assert len(SZSE_SESSION_DIGESTS) == 39
    frame = pd.DataFrame(
        {
            "date": pd.Timestamp(day),
            "underlying_code": ["159919.SZ"],
            "total_volume": 1,
            "call_volume": 1,
            "put_volume": 0,
            "open_interest": 1,
        }
    )
    assert verify_exchange_totals(frame, [day]) == {
        "szse_checked": 1,
        "szse_mismatches": [day],
        "szse_examples": {day: {"159919": [1, 1, 0, 1]}},
    }
    assert verify_exchange_totals(frame, ["2025-06-03"]) == {}


def test_position_aggregate_keeps_contract_sum_and_checks_each_volume(monkeypatch):
    import hashlib
    import json

    from scripts import fulla_option_events as events

    day = "2025-04-03"
    positions = dict.fromkeys(["159901", "159915", "159919", "159922"], 30)
    expected = {k: [12, 10, 2, 30] for k in positions}
    payload = json.dumps(expected, allow_nan=False, sort_keys=True).encode()
    monkeypatch.setitem(events.SZSE_SESSION_DIGESTS, day, hashlib.sha256(payload).hexdigest())
    stats = pd.DataFrame(
        {
            "date": pd.Timestamp(day),
            "underlying_code": [k + ".SZ" for k in positions],
            "total_volume": 12,
            "call_volume": 10,
            "put_volume": 2,
            "open_interest": 32,
        }
    )

    def pages(api, **params):
        assert api == "opt_mkt_d"
        return pd.DataFrame(
            {"ts_code": list(positions), "trade_date": "20250403", "exchange": "SZSE", "oi_total": 30}
        )

    report = events.reconcile_positions(stats, [day], SimpleNamespace(pages=pages))
    assert not report["szse_mismatches"] and report["szse_oi_differences"] == 4
    assert stats.open_interest.eq(32).all() and stats.exchange_open_interest.eq(30).all()
    assert stats.exchange_oi_source.eq("tushare.opt_mkt_d").all()
    assert events.verify_exchange_totals(stats.assign(put_volume=3), [day])["szse_mismatches"] == [day]


def test_market_position_archive_rejects_altered_daily_proof(monkeypatch):
    from scripts import fulla_option_events as events

    monkeypatch.setattr(events.subprocess, "check_output", lambda *args, **kwargs: b"{}")
    with pytest.raises(ValueError, match="integrity"):
        events.archived_positions("test:lake", ["2025-03-31"])


def test_surface_rolling_uses_only_missing_sessions_without_skipping_gaps(tmp_path, monkeypatch):
    from scripts import fulla_views

    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [PERIOD, DAY, LATER], "is_trading_day": [True] * 3}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    append(
        tmp_path,
        "etf_option_iv_surface",
        pd.DataFrame({"date": [DAY], "underlying_code": "510300.SH", "atm_iv": 0.3}),
        "history",
    )

    def verify(source, start, end, *, surface):
        assert start == end and start != DAY and surface
        return pd.DataFrame({"date": [start], "atm_iv": 0.2})

    monkeypatch.setattr(fulla_views, "_reconciled_stats", verify)
    frame = fulla_views.new_surfaces(tmp_path, PERIOD, LATER)
    assert frame.date.tolist() == [PERIOD, LATER] and frame.attrs["sealed_rows"] == 1
