from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_coverage, fulla_intraday, fulla_supplement
from scripts.fulla_views import institutional_funds


def test_all_contracts_have_automatic_refresh():
    names = {c.name for c in fulla_coverage.DEFAULT_CONTRACTS.list()}
    supplementary = fulla_supplement.planned("weekly")
    scheduled = [*fulla_coverage.APIS, *fulla_coverage.WEEKLY_EXTRA_DATASETS, *supplementary]
    assert sorted(scheduled) == sorted(names)
    assert set(fulla_supplement.planned("daily")) <= set(supplementary)
    assert fulla_supplement.planned("monthly") == supplementary
    for parent, view in [
        ("fund_portfolio", "institution_holdings"),
        ("option_daily", "option_stats"),
        ("news_flash", "concept_sentiment"),
        ("stock_news", "news_sentiment_daily"),
    ]:
        assert supplementary.index(parent) < supplementary.index(view)


@pytest.mark.parametrize("wrong", ["time", "date", "amount", "duplicate", None])
def test_auction_requires_independently_dated_tick(monkeypatch, wrong):
    def get(url, **kwargs):
        if "gtimg.cn/data" in url:
            stamp = "09:30:00" if wrong == "time" else "09:25:01"
            return SimpleNamespace(text=f'v_detail_data_sh600519=[0,"0/{stamp}/10/0/20/20000/B"];')
        day = "20261225" if wrong == "date" else "20261228"
        amount = 22000 if wrong == "amount" else 20000
        record = {"date": day, "data": [f"0930 10 20 {amount}"]}
        return SimpleNamespace(
            json=lambda: {"data": {"sh600519": {"data": [record] * (2 if wrong == "duplicate" else 1)}}}
        )

    monkeypatch.setattr(fulla_intraday, "get", get)
    if wrong:
        with pytest.raises(ValueError):
            fulla_intraday.auction("600519.SH", ["20261228"])
    else:
        frame = fulla_intraday.auction("600519.SH", ["20261228"])
        assert frame.volume.item() == 2000 and frame.time.item() == "09:25:01"


def test_only_public_institution_positions(tmp_path):
    data = pd.DataFrame(
        {
            "symbol": ["a", "b"],
            "date": ["20260930"] * 2,
            "fund_code": ["f"] * 2,
            "ann_date": ["20261001", "20261012"],
            "shares": [10.0, 20.0],
            "fetch_date": ["20261015"] * 2,
        }
    )
    fulla_coverage.append(tmp_path, "fund_portfolio", data, "test")
    holdings = institutional_funds(tmp_path, date(2026, 10, 10))
    assert holdings.symbol.tolist() == ["a"]
    assert fulla_coverage.append(tmp_path, "institution_holdings", holdings, "test")["added"] == 1
    stored = fulla_coverage.read(tmp_path, "institution_holdings")
    assert stored.ann_date.item() == date(2026, 10, 1)
    assert stored.holding_shares.item() == 10 and stored.institution_code.item() == "f"


def test_auction_and_minute_identity_across_providers(tmp_path):
    from scripts.fulla_coverage import append, read

    opening = pd.DataFrame({"date": ["20261228"], "symbol": ["x"], "time": ["09:25:01"], "price": [5.0]})
    assert append(tmp_path, "call_auction", opening, "tick")["added"] == 1
    assert append(tmp_path, "call_auction", opening.assign(time="09:25:00"), "bulk")["added"] == 0
    assert read(tmp_path, "call_auction")["_source"].tolist() == ["tick"]
    with pytest.raises(ValueError):
        append(tmp_path, "call_auction", opening.drop(columns="time"), "bad")
    minute = opening.drop(columns="price").assign(close=5.0, freq="1min", time="15:00:00")
    assert append(tmp_path, "stock_minute", minute, "one")["added"] == 1
    assert append(tmp_path, "stock_minute", minute.assign(time="14:59:00"), "two")["added"] == 0
    assert append(tmp_path, "stock_minute", minute.assign(date="20261229"), "two")["added"] == 1


def test_missed_monthly_and_weekly_passes_catch_up():
    from scripts.fulla_status import scheduled_mode

    prior = {"weekly": "2026-12-26", "monthly": "2026-12-05"}
    assert scheduled_mode("daily", date(2027, 1, 1), prior) == "daily"
    assert scheduled_mode("weekly", date(2027, 1, 2), prior) == "monthly"
    assert scheduled_mode("daily", date(2027, 1, 4), prior) == "monthly"
    done = {"weekly": "2027-01-02", "monthly": "2027-01-02"}
    assert scheduled_mode("weekly", date(2027, 1, 3), done) == "monthly"
    assert scheduled_mode("daily", date(2027, 1, 4), done) == "daily"
    assert scheduled_mode("daily", date(2027, 1, 11), done) == "weekly"
    assert scheduled_mode("daily", date(2027, 1, 11), {}) == "monthly"


def test_health_is_not_just_a_cached_row_count():
    from scripts.fulla_status import check, classify

    items = {
        "a": {"rows": 5, "state": "partial"},
        "b": {"rows": 0, "state": "failed", "error": "permission"},
        "c": {"rows": 0, "state": "not_cached"},
        "d": {"rows": 4, "state": "empty", "freshness": "within_limit"},
        "e": {"rows": 4, "state": "conflict"},
        "f": {"rows": 4, "state": "ok", "primary_error": "permission"},
        "g": {"rows": 4, "state": "ok", "freshness": "stale"},
        "h": {"rows": 4, "state": "deferred"},
        "i": {"rows": 0, "state": "empty"},
    }
    health = classify(items)
    assert health["missing"] == ["b", "c", "i"]
    assert health["retry"] == ["a", "b", "g", "h", "i"]
    assert health["fallback"] == ["f"]
    assert "e" in health["review"]
    with pytest.raises(SystemExit, match="Incomplete"):
        check({"coverage": items})


def test_disclosures_recover_missed_days_after_window(tmp_path, monkeypatch):
    from scripts import fulla_cycle as cycle

    name = "financial_balance"
    monkeypatch.setattr(cycle, "WEEKLY_EXTRA_DATASETS", [name])
    folder = tmp_path / "market_data" / "quarterly" / name
    folder.mkdir(parents=True)
    before = pd.DataFrame(
        {
            "symbol": ["a"],
            "pub_date": ["2026-10-30"],
            "report_date": ["2026-09-30"],
            "report_type": ["1"],
            "total_assets": [10.0],
        }
    )
    before.to_parquet(folder / "old.parquet")
    end = date(2026, 12, 28)

    def query(req):
        if req.start == end:
            return SimpleNamespace(error="unavailable", data=None)
        return SimpleNamespace(error=None, data=before.assign(pub_date=str(req.start)))

    provider = SimpleNamespace(fetch=query)
    got = cycle.weekly(tmp_path / "market_data", end, 2, provider)[name]
    assert got["appended"] == 1 and got["retry_days"] == ["2026-12-28"]
    provider.fetch = lambda req: SimpleNamespace(error=None, data=before.assign(pub_date=str(req.start)))
    retry = cycle.weekly(
        tmp_path / "market_data", date(2027, 2, 2), 1, provider, backlog={name: got["retry_days"]}
    )
    assert retry[name]["appended"] == 2 and "warning" not in retry[name]


def test_health_reconciles_receipt_and_previous_weekly_failure(monkeypatch):
    from qdata import time_utils
    from scripts.fulla_health import check_receipt

    monkeypatch.setattr(time_utils, "shanghai_today", lambda: date(2026, 12, 28))
    names = [c.name for c in fulla_coverage.DEFAULT_CONTRACTS.list()]
    doc = {"snapshot_id": "test", "metadata": {"rows": dict.fromkeys(names, 1)}}
    coverage = {name: {"state": "ok", "rows": 1} for name in names}
    state = {"snapshot": "test", "weekly": "2026-12-26", "monthly": "2026-12-05", "coverage": coverage}
    data = {"v2_snapshot_id": "test", "routine": state}
    check_receipt(doc, data)
    state["wide_retry"] = ["foreign_trade"]
    with pytest.raises(ValueError, match="foreign_trade"):
        check_receipt(doc, data)
    state["wide_retry"] = []
    coverage["stock_daily"]["rows"] = 2
    with pytest.raises(ValueError, match="totals"):
        check_receipt(doc, data)
    state["snapshot"] = "old"
    with pytest.raises(ValueError, match="CURRENT"):
        check_receipt(doc, data)


@pytest.mark.parametrize(
    ("code", "units", "amount", "shares"),
    [
        ("600030.SH", 1836, "4674456.20", 183600),
        ("688981.SH", 126957, "3232325.22", 126957),
    ],
)
def test_dated_opening_snapshot_after_tick_rollover(monkeypatch, code, units, amount, shares):
    symbol = "sh" + code.split(".")[0]
    data = [
        {"date": "20261229", "data": ["0930 25.46 0 0.00"]},
        {"date": "20261228", "data": [f"0930 25.46 {units} {amount}"]},
    ]

    def get(url, **kwargs):
        assert "day/query" in url
        return SimpleNamespace(json=lambda: {"data": {symbol: {"data": data}}})

    monkeypatch.setattr(fulla_intraday, "get", get)
    opens = {(code, "20261228"): 25.46}
    frame = fulla_intraday.auction(code, ["20261228"], opens)
    assert frame.volume.item() == shares and frame.time.item() == "09:30:00"
    with pytest.raises(ValueError):
        fulla_intraday.auction(code, ["20261228"], {(code, "20261228"): 25.47})
    data[1]["data"] = [f"0931 25.46 {units} {amount}"]
    with pytest.raises(ValueError):
        fulla_intraday.auction(code, ["20261228"], opens)


def test_live_opening_odd_lots_reconciled(monkeypatch):
    def get(url, **kwargs):
        if "gtimg.cn/data" in url:
            return SimpleNamespace(text='v_detail_data_sh600030=[0,"0/09:25:02/25.46/0/1836/4675220/B"];')
        record = {"date": "20261229", "data": ["0930 25.46 1836 4674456.20"]}
        return SimpleNamespace(json=lambda: {"data": {"sh600030": {"data": [record]}}})

    monkeypatch.setattr(fulla_intraday, "get", get)
    frame = fulla_intraday.auction("600030.SH", ["20261229"], {("600030.SH", "20261229"): 25.46})
    assert frame.volume.item() == 183630 and frame.amount.item() == 4675220
    assert frame.time.item() == "09:25:02"


def test_failed_monthly_refresh_is_retried_at_full_scope():
    from scripts.fulla_status import check, scheduled_mode

    state = {"monthly": "2026-12-26", "weekly": "2026-12-26", "wide_retry": ["foreign_trade"]}
    assert scheduled_mode("daily", date(2026, 12, 28), state) == "weekly"
    state["retry_mode"] = "monthly"
    assert scheduled_mode("daily", date(2026, 12, 28), state) == "monthly"
    with pytest.raises(SystemExit, match="no_data"):
        check({"coverage": {"no_data": {"state": "conflict", "rows": 0}}})


@pytest.mark.parametrize("case", ["replay", "amount", "volume", "price", "source", "star", "stamp"])
def test_archive_tick_retained_only_for_exact_tencent_snapshot_replay(tmp_path, case):
    source = "tencent.opening_print"
    tick = pd.DataFrame(
        {
            "date": ["20261228"],
            "symbol": ["688001.SH" if case == "star" else "600519.SH"],
            "time": ["09:25:01"],
            "price": [10.0],
            "volume": [2015],
            "amount": [20150.0],
        }
    )
    assert fulla_coverage.append(tmp_path, "call_auction", tick, source)["added"] == 1
    snapshot = tick.assign(time="09:30:00", volume=2000, amount=20000.0)
    if case in ("volume", "amount", "price"):
        snapshot[case] += 1
    if case == "stamp":
        snapshot["time"] = "09:25:02"
    report = fulla_coverage.append(
        tmp_path, "call_auction", snapshot, "other" if case == "source" else source
    )
    assert report["added"] == 0
    if case == "replay":
        assert report["state"] == "ok" and report["verified_opening_replays"] == 1
    else:
        assert report["state"] == "conflict"
    kept = fulla_coverage.read(tmp_path, "call_auction")
    assert kept.volume.item() == 2015 and kept.time.item() == "09:25:01"
