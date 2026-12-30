"""Regression coverage for provider paging, announcement identity and units."""

import json
from datetime import date
from types import SimpleNamespace

import pandas as pd

from qdata.providers.eastmoney import EastMoneyF10Provider
from qdata.providers.macro import MacroFreeProvider
from qdata.providers.spi import ProviderRequest, ProviderResponse
from qdata.providers.tencent import parse_tencent_kline_bars
from qdata.providers.tushare import (
    TushareProvider,
    _normalize_fina_indicator,
    _normalize_financial_balance,
    _normalize_financial_cashflow,
    _normalize_financial_income,
)
from qdata.providers.tushare_etf import TushareETFProvider, TushareHTTPClient


def test_macro_string_windows(monkeypatch):
    provider = MacroFreeProvider()
    monkeypatch.setattr(provider, "_fetch_bond_yield", lambda start, end: ProviderResponse(data=(start, end)))
    result = provider.fetch(ProviderRequest("bond_yield", start="20260105", end="2026-01-06"))
    assert result.data == (date(2026, 1, 5), date(2026, 1, 6))


def test_eastmoney_keeps_original_and_restatement():
    rows = [
        {"REPORT_DATE": "2025-12-31", "NOTICE_DATE": day, "NETPROFIT": amount}
        for day, amount in [("2026-03-01", 1), ("2026-04-01", 2)]
    ]
    provider = EastMoneyF10Provider(http_get_json=lambda *_: (200, {"result": {"data": rows}}))
    response = provider.fetch(ProviderRequest("financial_income", parameters={"instruments": ["600000.SH"]}))
    assert response.error is None
    assert response.data.net_profit.tolist() == [1, 2]


def test_range_paging_listing_scope_and_repeated_page_rejection():
    def fetch(limit, offset, **kwargs):
        assert kwargs == {"start_date": "20250101", "end_date": "20250103"}
        count = limit if offset == 0 else 1
        return pd.DataFrame(
            {
                "ts_code": range(offset, offset + count),
                "end_date": "20241231",
                "ann_date": "20250102",
                "trade_date": "20250102",
                "north_money": 2,
            }
        )

    def basic(list_status, **kwargs):
        return pd.DataFrame({"ts_code": [list_status]})

    pro = SimpleNamespace(income_vip=fetch, moneyflow_hsgt=fetch, stock_basic=basic)
    provider = TushareProvider(pro_api=pro)
    for name in ("north_money", "financial_income"):
        result = provider.fetch(ProviderRequest(name, start="2025-01-01", end="2025-01-03"))
        assert not result.error and len(result.data) == 1001
    info = provider.fetch(ProviderRequest("stock_info", start="2025-01-01"))
    assert set(info.data.symbol) == {"L", "P", "D"}
    pro.daily = lambda limit, **kwargs: pd.DataFrame({"ts_code": range(limit)})
    assert "overlapping" in provider.fetch(ProviderRequest("stock_daily", start="20250102")).error


def test_disclosure_fields_do_not_confuse_turnover_and_days():
    raw = pd.DataFrame(
        {
            "ts_code": ["A"],
            "end_date": [20250930],
            "invturn_days": [30],
            "c_paid_goods_s": [7],
            "c_paid_to_for_empl": [8],
            "fv_value_chg_gain": [34],
            "total_cur_liab": [9],
            "defer_tax_assets": [28],
        }
    )
    assert "inventory_turnover" not in _normalize_fina_indicator(raw)
    assert _normalize_financial_cashflow(raw).goods_service_cash.item() == 7
    assert _normalize_financial_cashflow(raw).employee_cash.item() == 8
    assert _normalize_financial_income(raw).fair_value_change_income.item() == 34
    assert _normalize_financial_balance(raw).current_liabilities.item() == 9
    assert _normalize_financial_balance(raw).deferred_tax_assets.item() == 28


def test_no_fabricated_tencent_turnover_or_adjustment():
    payload = {"data": {"sh510300": {"day": [["2025-01-02", 3, 3, 4, 2, 500]]}}}
    assert not parse_tencent_kline_bars(payload, "sh510300", adjust="hfq")
    assert parse_tencent_kline_bars(payload, "sh510300")[0]["amount"] is None


def test_http_rate_limit_and_adj_factor(monkeypatch):
    calls = []

    def post(url, payload):
        calls.append(payload["api_name"])
        if len(calls) == 1:
            return 200, b'{"code": 2002, "msg":"rate limit"}'
        item = {"trade_date": "20260105"}
        if calls[-1] == "fund_daily":
            item.update(open=1, high=2, low=1, close=2, vol=3, amount=4)
        else:
            item["adj_factor"] = 1.2
        return 200, json.dumps(
            {"code": 0, "data": {"fields": list(item), "items": [list(item.values())]}}
        ).encode()

    monkeypatch.setattr("qdata.providers.tushare_etf.time.sleep", lambda _: None)
    provider = TushareETFProvider(client=TushareHTTPClient(http_post=post))
    result = provider.fetch(ProviderRequest("etf_hist", instruments=("510300.SH",)))
    assert not result.error
    assert calls == ["fund_daily", "fund_daily", "fund_adj"]
    assert result.data.adj_factor.item() == 1.2
