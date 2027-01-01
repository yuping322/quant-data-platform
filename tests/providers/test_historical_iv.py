from datetime import date

import pandas as pd
import pytest

from qdata.providers import ProviderRegistry, ProviderRequest, register_tushare_etf_provider
from qdata.providers import _exchange_options as exchange
from qdata.providers import tushare_etf as etf
from scripts.provider_probe import check

DAY = date(2025, 4, 1)
SH = [
    ("10008387.SH", "510050C2506A02500", "50ETF购6月2450A"),
    ("10008388.SH", "510050P2506A02500", "50ETF沽6月2450A"),
]
SZ = [
    ("90005287.SZ", "159919C2505M004400A", "沪深300ETF购5月4329A"),
    ("90005288.SZ", "159919P2505M004400A", "沪深300ETF沽5月4329A"),
]


def _panels(monkeypatch, case):
    basics = pd.DataFrame(
        {
            "ts_code": [x[0] for x in SH + SZ],
            "name": [x[2] for x in SH + SZ],
            "opt_code": ["OP510050"] * 2 + ["OP159919"] * 2,
            "exchange": ["SSE", "SSE", "SZSE", "SZSE"],
            "call_put": ["C", "P"] * 2,
            "maturity_date": ["20250625"] * 2 + ["20250528"] * 2,
            "list_date": "20250101",
            "exercise_price": [2.45, 2.45, 4.329, 4.329],
        }
    )
    quotes = pd.DataFrame(
        {
            "ts_code": basics.ts_code,
            "trade_date": "20250401",
            "close": [0.10, 0.13, 0.20, 0.18],
            "oi": 4,
            "vol": 3,
            "amount": 200,
        }
    )
    if case == "strike":
        basics.loc[1, "exercise_price"] = 2.50
    if case == "late_listing":
        basics.loc[0, "list_date"] = "20250402"
    if case == "wrong_day":
        quotes["trade_date"] = "20250331"
    if case == "duplicate":
        quotes = pd.concat([quotes, quotes.iloc[:1]], ignore_index=True)
    if case == "partial":
        quotes.loc[1, "close"] = 0
    if case == "missing":
        quotes = quotes.iloc[1:]

    def pages(self, api_name, params):
        if api_name == "trade_cal":
            return pd.DataFrame({"cal_date": ["20250401"]})
        raw = basics if api_name == "opt_basic" else quotes
        return raw.loc[raw.ts_code.str.endswith(".SH" if params["exchange"] == "SSE" else ".SZ")].copy()

    monkeypatch.setattr(etf.TushareETFProvider, "_pages", pages)
    monkeypatch.setattr(etf, "shanghai_today", lambda: DAY if case == "live" else date(2025, 4, 2))
    calls = []

    def shanghai(day):
        calls.append(day)
        if case == "failed":
            raise exchange.Pending("SSE_date")
        return SH[:1] if case == "truncated" else SH

    monkeypatch.setattr(exchange, "_shanghai", shanghai)
    monkeypatch.setattr(exchange, "_shenzhen", lambda day: SZ)
    return calls


def test_historical_iv_uses_both_exchanges_with_explicit_evidence(monkeypatch):
    calls = _panels(monkeypatch, "valid")
    req = ProviderRequest("etf_option_iv_surface", (), DAY, DAY)
    response = etf.TushareETFProvider(token="test").fetch(req)
    assert not response.error and response.data.atm_iv.gt(0).all()
    assert set(response.data.underlying_code) == {"510050.SH", "159919.SZ"}
    assert calls == [DAY.isoformat()]
    assert len(response.data.attrs["contract_evidence_sha256"][calls[0]]) == 64
    registry = ProviderRegistry()
    bindings = register_tushare_etf_provider(registry, tushare_token="test")
    binding = next(b for b in bindings if b.dataset == req.dataset)
    report = check(registry, binding, req)
    assert report["status"] == "ok" and report["contract_source"] == "SSE+SZSE"
    assert report["exchange_terms"] == 4 and report["session_valid"]


@pytest.mark.parametrize(
    "case",
    ["wrong_day", "late_listing", "truncated", "duplicate", "partial", "strike", "missing", "failed"],
)
def test_unproved_iv_is_never_accepted(monkeypatch, case):
    _panels(monkeypatch, case)
    response = etf.TushareETFProvider(token="test").fetch(
        ProviderRequest("etf_option_iv_surface", (), DAY, DAY)
    )
    assert response.error and response.data is None


def test_live_master_does_not_require_another_source(monkeypatch):
    calls = _panels(monkeypatch, "live")
    req = ProviderRequest("etf_option_iv_surface", (), DAY, DAY)
    response = etf.TushareETFProvider(token="test").fetch(req)
    assert not response.error and not calls
    assert len(response.data) == 2 and "contract_evidence_sha256" not in response.data.attrs
