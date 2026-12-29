import json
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


def test_no_partial_oldest_minute_session_or_duplicate(monkeypatch):
    rows = [
        {"day": day + " 09:31:00", "open": 3, "high": 4, "low": 2, "close": 3, "volume": 100}
        for day in ["2026-12-25", "2026-12-28"]
    ]
    monkeypatch.setattr(
        fulla_intraday, "get", lambda *a, **kw: SimpleNamespace(text="=(" + json.dumps(rows) + ");")
    )
    args = ("000300.SH", "index_code", ["20261225", "20261228"])
    data = fulla_intraday.minutes(*args)
    assert data.index_code.tolist() == ["000300.SH"] and data.date.item() == date(2026, 12, 28)
    rows.append(rows[-1])
    with pytest.raises(ValueError):
        fulla_intraday.minutes(*args)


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
