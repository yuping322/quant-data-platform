"""An isolated ETF request must not relabel another fund's observations."""

from datetime import date

import pandas as pd
import pytest

from qdata.providers import ProviderRequest, TushareETFProvider

DAY = date(2026, 12, 29)
CODE = "510300.SH"


def fetch(dataset, endpoint, parameters=None, **changes):
    class Client:
        def query(self, api, **kwargs):
            row = {
                "ts_code": CODE,
                "trade_date": "20261229",
                "end_date": "20261229",
                "ann_date": "20261230",
                "unit_nav": 4,
                "fd_share": 300,
                "adj_factor": 1,
                "open": 4,
                "close": 4,
                "high": 4,
                "low": 4,
                "vol": 10,
                "amount": 4,
            }
            if api == endpoint:
                row.update(changes)
            return pd.DataFrame(row, index=[0, 1] if isinstance(row["ts_code"], list) else [0])

    return TushareETFProvider(client=Client()).fetch(
        ProviderRequest(dataset, (CODE,), DAY, DAY, parameters=parameters or {})
    )


@pytest.mark.parametrize(
    "dataset,api",
    [
        ("etf_share_flow", "fund_share"),
        ("etf_nav_premium", "fund_nav"),
        ("etf_hist", "fund_daily"),
        ("etf_hist", "fund_adj"),
    ],
)
@pytest.mark.parametrize(
    "changes",
    [
        {"ts_code": [CODE, "510300.OF"]},
        {"ts_code": None},
        {"trade_date": "20261230", "end_date": "20261230"},
        {"trade_date": "20261228", "end_date": "20261228"},
    ],
)
def test_rejects_whole_reply_when_provider_ignores_filter(dataset, api, changes):
    result = fetch(dataset, api, **changes)
    assert result.error and result.data is None


@pytest.mark.parametrize(
    "dataset,api,field",
    [
        ("etf_share_flow", "fund_share", "fd_share"),
        ("etf_nav_premium", "fund_nav", "unit_nav"),
    ],
)
def test_conflicting_observations_are_not_resolved_by_page_order(dataset, api, field):
    assert fetch(dataset, api, ts_code=[CODE, CODE], **{field: [1, 2]}).error
    identical = fetch(dataset, api, ts_code=[CODE, CODE])
    assert not identical.error and len(identical.data) == 1


def test_strict_price_probe_rejects_ambiguous_bars_before_deduplication():
    reply = {"ts_code": [CODE, CODE], "close": [4, 5]}
    strict = fetch("etf_hist", "fund_daily", {"reject_conflicting_prices": True}, **reply)
    assert strict.error and strict.data is None
    assert fetch("etf_hist", "fund_daily", **reply).data.close.item() == 5


def test_ambiguous_matched_close_cannot_be_used_as_nav_evidence():
    prices = pd.DataFrame({"etf_code": CODE, "date": 20261229, "close": [4, 5]})
    result = fetch("etf_nav_premium", "fund_nav", {"existing_prices": prices})
    assert result.error and result.data is None
    prices.loc[1, "etf_code"] = "159919.SZ"
    valid = fetch("etf_nav_premium", "fund_nav", {"existing_prices": prices})
    assert valid.data.premium_rate.item() == 0
