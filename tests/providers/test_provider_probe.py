from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from qdata.providers import (
    TUSHARE_ETF_HIST_BINDING,
    TUSHARE_ETF_NAV_PREMIUM_BINDING,
    ProviderRegistry,
    ProviderRequest,
    ProviderResponse,
    TushareHTTPClient,
    default_bindings,
    register_free_providers,
    register_tushare_etf_provider,
    register_tushare_provider,
)
from scripts.provider_probe import check, sample

DAY = date(2026, 12, 29)


def test_every_declared_source_has_matching_native_endpoint():
    registry = ProviderRegistry()
    bindings = (
        register_free_providers(registry)
        + register_tushare_provider(registry)
        + register_tushare_etf_provider(registry)
    )
    endpoints = {(b.dataset, b.source_id): b.endpoint for b in bindings}
    for spec in default_bindings():
        assert spec.source_id in registry
        assert endpoints[spec.dataset, spec.source_id] == spec.endpoint


def test_registered_fx_sources_are_independent(monkeypatch):
    import sys

    registry = ProviderRegistry()
    register_free_providers(registry)
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(currency_boc_safe=pd.DataFrame))
    calls = []

    def fetch(url, params, **kwargs):
        calls.append(params)
        if len(calls) == 1:
            raise requests.Timeout
        return SimpleNamespace(
            status_code=200,
            content=b"observation_date,DEXCHUS\n2026-12-29,7.1",
            raise_for_status=lambda: None,
        )

    monkeypatch.setattr(requests, "get", fetch)
    req = ProviderRequest("currency_exchange_rate", start=DAY, end=DAY)
    assert registry.get("akshare.safe.currency_exchange_rate").fetch(req).error
    assert not calls
    result = registry.get("fred.csv.currency_exchange_rate").fetch(req)
    assert result.data["_source"].item() == "fred.csv.currency_exchange_rate"
    assert calls == [{"cosd": DAY.isoformat(), "coed": DAY.isoformat()}] * 2


def test_akshare_market_normalizes_units_and_verifies_only_open_dates(monkeypatch):
    import sys

    registry = ProviderRegistry()
    register_free_providers(registry)

    def prices(**kwargs):
        assert kwargs["adjust"] == "" and kwargs["symbol"] == "600519"
        return pd.DataFrame({"日期": [DAY], "收盘": [99.0], "成交量": [9], "成交额": [89100]})

    monkeypatch.setitem(
        sys.modules,
        "akshare",
        SimpleNamespace(
            stock_zh_a_hist=prices,
            tool_trade_date_hist_sina=lambda: pd.DataFrame({"trade_date": ["2026-12-28", DAY.isoformat()]}),
        ),
    )
    provider = registry.get("akshare.eastmoney.stock_zh_a_hist")
    frame = provider.fetch(ProviderRequest("stock_daily", ("600519.SH",), DAY, DAY)).data
    assert frame.volume.item() == 900 and frame.amount.item() == 89100
    assert frame.symbol.item() == "600519.SH" and frame.adjust.item() == "none"
    calendar = registry.get("akshare.sse.tool_trade_date_hist_sina")
    days = calendar.fetch(ProviderRequest("trading_calendar", start=DAY, end=DAY)).data
    assert days.date.tolist() == [DAY.isoformat()] and days.is_trading_day.all()


def test_probe_never_prints_errors_and_checks_pit_key(monkeypatch):
    registry = ProviderRegistry()
    binding = next(b for b in register_tushare_provider(registry) if b.dataset == "stock_valuation")
    provider = registry.get(binding.source_id)
    req = sample(binding, DAY, DAY)
    monkeypatch.setattr(provider, "fetch", lambda r: ProviderResponse(error="private"))
    assert check(registry, binding, req) == {"status": "fetch_failed"}
    frame = pd.DataFrame({"symbol": ["600519.SH"], "date": [DAY]})
    monkeypatch.setattr(provider, "fetch", lambda r: ProviderResponse(data=frame))
    assert check(registry, binding, req)["missing_keys"] == ["pub_date"]
    frame["pub_date"] = DAY
    assert check(registry, binding, req)["status"] == "ok"


def test_premium_probe_joins_registered_daily_prices_to_nav_without_exposing_values(monkeypatch):
    registry = ProviderRegistry()
    register_tushare_etf_provider(registry, tushare_token="unused")
    binding = TUSHARE_ETF_NAV_PREMIUM_BINDING
    request = sample(binding, DAY, DAY)
    assert sample(TUSHARE_ETF_HIST_BINDING, DAY, DAY).parameters == {
        **request.parameters,
        "reject_conflicting_prices": True,
    }
    calls = []

    def query(self, api, *, params):
        calls.append((api, params["ts_code"], params["start_date"], params["end_date"]))
        days = ["20261229", "20261228"]
        data = pd.DataFrame({"ts_code": request.instruments[0], "trade_date": days})
        if api == "fund_daily":
            return data.assign(open=4, high=5, low=3, close=[4.312, 3.865], vol=100, amount=400)
        if api == "fund_adj":
            return data.assign(adj_factor=1.0)
        assert api == "fund_nav"
        return data.assign(nav_date=days, unit_nav=4.0, accum_nav=4.2, ann_date="20261230").iloc[::-1]

    monkeypatch.setattr(TushareHTTPClient, "query", query)
    result = check(registry, binding, request)
    assert result == {
        "status": "ok",
        "rows": 2,
        "verified_premium_formula": 2,
        "session_valid": True,
        "partition_valid": True,
        "duplicates": 0,
        "missing_keys": [],
        "null_keys": [],
    }
    assert {call[0] for call in calls} >= {"fund_daily", "fund_nav"}
    assert {call[1:] for call in calls} == {(request.instruments[0], "20261130", "20261229")}
    assert "existing_prices" not in request.parameters


@pytest.mark.parametrize(
    "leg,issue",
    [
        ("price", "error"),
        ("price", "empty"),
        ("price", "no_close"),
        ("price", "duplicate"),
        ("price", "other_code"),
        ("price", "missing_target"),
        ("price", "outside"),
        ("price", "fallback"),
        ("price", "zero_price"),
        ("price", "nonfinite"),
        ("nav", "error"),
        ("nav", "no_close"),
        ("nav", "duplicate"),
        ("nav", "other_code"),
        ("nav", "missing_target"),
        ("nav", "wrong_date"),
        ("nav", "partial"),
        ("nav", "missing_premium"),
        ("nav", "wrong_formula"),
        ("nav", "zero_nav"),
        ("nav", "nonfinite"),
        ("nav", "wrong_close"),
        ("nav", "fallback"),
    ],
)
def test_premium_probe_rejects_incomplete_or_conflicting_evidence(leg, issue):
    registry = ProviderRegistry()
    binding = TUSHARE_ETF_NAV_PREMIUM_BINDING
    request = sample(binding, DAY, DAY)
    code = request.instruments[0]
    bars = pd.DataFrame({"etf_code": code, "date": [date(2026, 12, 28), DAY], "close": [4.312, 3.865]})
    nav = bars.assign(unit_nav=4.0, premium_rate=bars.close / 4.0 - 1, ann_date=DAY)

    def reply(frame, kind):
        if kind != leg:
            return ProviderResponse(data=frame)
        if issue == "error":
            return ProviderResponse(error="private credential")
        if issue == "fallback":
            return ProviderResponse(data=frame, metadata={"actual_source": "private credential"})
        damaged = {
            "empty": frame.iloc[:0],
            "no_close": frame.drop(columns="close"),
            "duplicate": pd.concat([frame, frame.iloc[:1].assign(close=5.0)]),
            "other_code": frame.assign(etf_code="510300.OF"),
            "missing_target": frame.iloc[:1],
            "outside": frame.assign(date=[date(2026, 10, 1), DAY]),
            "wrong_date": frame.assign(date=[date(2026, 12, 25), DAY]),
            "partial": frame.iloc[1:],
            "zero_price": frame.assign(close=0.0),
            "nonfinite": frame.assign(close=float("inf")),
            "missing_premium": frame.assign(premium_rate=None),
            "wrong_formula": frame.assign(premium_rate=0.0),
            "zero_nav": frame.assign(unit_nav=0.0),
            "wrong_close": frame.assign(close=5.0, premium_rate=0.25),
        }
        return ProviderResponse(data=damaged[issue])

    def history(req):
        assert req.dataset == "etf_hist" and req.instruments == request.instruments
        assert (req.start, req.end) == (request.start, request.end)
        assert req.parameters == {**request.parameters, "reject_conflicting_prices": True}
        return reply(bars, "price")

    def premium(req):
        assert leg == "nav"
        assert req.parameters["existing_prices"].close.tolist() == bars.close.tolist()
        return reply(nav, "nav")

    registry.register(TUSHARE_ETF_HIST_BINDING.source_id, SimpleNamespace(fetch=history))
    registry.register(binding.source_id, SimpleNamespace(fetch=premium))
    result = check(registry, binding, request)
    assert result["status"] in {"invalid", "fetch_failed"}
    assert all(value not in str(result) for value in (code, "4.312", "private credential"))


def test_http_provider_uses_same_token_resolution_and_redacts_errors(monkeypatch):
    import pytest

    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    monkeypatch.setenv("QDATA_TUSHARE_TOKEN", "dummy-secret")
    client = TushareHTTPClient(http_post=lambda url, data: (200, b'{"code":1,"msg":"dummy-secret"}'))
    assert client.token == "dummy-secret"
    with pytest.raises(RuntimeError) as exc:
        client.query("fund_share")
    assert "dummy-secret" not in str(exc.value)


def test_fxcm_offshore_cannot_fill_onshore_rate(monkeypatch):
    from qdata.contracts import DEFAULT_CONTRACTS
    from qdata.providers import TushareETFProvider

    provider = TushareETFProvider(token="test")
    monkeypatch.setattr(
        provider, "_pages", lambda *a, **kw: pd.DataFrame({"trade_date": ["20261229"], "bid_close": [7.12]})
    )
    data = provider.fetch(ProviderRequest("currency_exchange_rate", start=DAY, end=DAY)).data
    assert "usd_cnh" in DEFAULT_CONTRACTS.get("currency_exchange_rate").field_names
    assert data.usd_cnh.item() == 7.12
    assert "usd_cny" not in data


def test_renamed_akshare_market_and_macro_endpoints(monkeypatch):
    import sys

    from qdata.providers import MacroFreeProvider
    from qdata.providers.akshare_market import AkShareMarketProvider

    sdk = SimpleNamespace(
        calendar_trade_date_hist_sina=lambda: pd.DataFrame({"trade_date": [DAY]}),
        stock_zh_a_hist_em=lambda **kw: pd.DataFrame({"日期": [DAY], "收盘": [100], "成交量": [12]}),
        fx_central_parity_safe=lambda: pd.DataFrame({"日期": [DAY], "美元": [713.35]}),
        bond_zh_us_yield_em=lambda **kw: pd.DataFrame({"日期": [DAY], "中国国债收益率10年": [2.3]}),
    )
    monkeypatch.setitem(sys.modules, "akshare", sdk)
    market = AkShareMarketProvider()
    assert (
        market.fetch(ProviderRequest("trading_calendar", start=DAY, end=DAY)).data.date.item()
        == DAY.isoformat()
    )
    assert market.fetch(ProviderRequest("stock_daily", ("600519.SH",), DAY, DAY)).data.volume.item() == 1200
    macro = MacroFreeProvider(fx_source="safe")
    assert (
        round(
            macro.fetch(ProviderRequest("currency_exchange_rate", start=DAY, end=DAY)).data.usd_cny.item(), 4
        )
        == 7.1335
    )
    assert len(macro.fetch(ProviderRequest("bond_yield", start=DAY, end=DAY)).data) == 1


def test_registry_kline_rejects_partial_prices_and_records_actual_source(monkeypatch):
    registry = ProviderRegistry()
    bindings = register_free_providers(registry)
    primary = "akshare.eastmoney.stock_zh_a_hist"
    binding = next(b for b in bindings if b.source_id == primary)
    req = ProviderRequest("stock_daily", ("600519.SH", "600000.SH"), DAY, DAY)
    bars = pd.DataFrame(
        {
            "symbol": list(req.instruments),
            "date": DAY,
            "open": 9,
            "high": 10,
            "low": 8,
            "close": 10,
            "adjust": "none",
        }
    )
    for name, frame in [
        (primary, bars.iloc[:1]),
        ("tencent.quote.stock_daily", bars.assign(low=11)),
        ("sina.quote.stock_daily", bars),
    ]:
        monkeypatch.setattr(registry.get(name), "fetch", lambda r, data=frame: ProviderResponse(data=data))
    result = registry.fetch(primary, req)
    assert result.data["_source"].tolist() == ["sina.quote.stock_daily"] * 2
    assert result.metadata["failed_sources"] == [primary, "tencent.quote.stock_daily"]
    assert result.metadata["requested_source"] == primary
    assert len(registry.get(primary).fetch(req).data) == 1
    probe = check(registry, binding, req)
    assert probe["status"] == "fallback" and probe["actual_source"] == "sina.quote.stock_daily"
    for bad in (
        bars.assign(adjust="qfq"),
        bars.assign(symbol="000001.SZ"),
        bars.assign(close=None),
        bars.assign(date="2025-01-01"),
        bars.assign(_source=primary),
        pd.concat([bars, bars]),
    ):
        monkeypatch.setattr(
            registry.get("sina.quote.stock_daily"), "fetch", lambda r, data=bad: ProviderResponse(data=data)
        )
        assert registry.fetch(primary, req).error


def test_market_rate_limit_shared_by_public_adapters(monkeypatch):
    import sys

    from qdata.providers import _kline

    registry = ProviderRegistry()
    register_free_providers(registry)
    calls = []
    now = [1000.0]
    monkeypatch.setattr(_kline, "time", SimpleNamespace(monotonic=lambda: now[0]))

    def blocked(*args, **kwargs):
        calls.append(1)
        response = requests.Response()
        response.status_code = 429
        response.headers["Retry-After"] = "600"
        raise requests.HTTPError(response=response)

    monkeypatch.setattr(requests, "get", blocked)
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(stock_zh_a_hist=blocked))
    req = ProviderRequest("index_daily", ("000300.SH",), DAY, DAY)
    assert registry.get("eastmoney.kline.index_daily").fetch(req).error
    stock = registry.get("akshare.eastmoney.stock_zh_a_hist")
    stock_req = ProviderRequest("stock_daily", ("600519.SH",), DAY, DAY)
    now[0] += 500
    assert "cooling down" in stock.fetch(stock_req).error and len(calls) == 1
    now[0] += 101
    assert stock.fetch(stock_req).error and len(calls) == 2


def test_akshare_timeout_and_tls_errors_are_distinguished(monkeypatch):
    import sys

    from qdata.providers.akshare_market import AkShareMarketProvider

    calls = []

    def prices(timeout, **kwargs):
        calls.append(timeout)
        raise requests.exceptions.SSLError("private")

    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(stock_zh_a_hist=prices))
    result = AkShareMarketProvider().fetch(ProviderRequest("stock_daily", ("600519.SH",), DAY, DAY))
    assert result.error
    assert calls == [15]


def test_429_defers_remaining_instruments_without_a_second_request():
    from qdata.providers.eastmoney import EastMoneyMarketProvider

    calls = []

    def reject(url, params):
        calls.append(params["secid"])
        response = requests.Response()
        response.status_code = 429
        response.raise_for_status()

    request = ProviderRequest("index_daily", ("000300.SH", "000905.SH"), DAY, DAY)
    result = EastMoneyMarketProvider(http_get=reject).fetch(request)
    assert result.error and "cooling down" in result.metadata["failed_instruments"]["000905.SH"]
    assert set(result.metadata["failed_instruments"]) == set(request.instruments)
    assert calls == ["1.000300"]


def test_wrapped_reset_stops_both_adapters_without_more_attempts(monkeypatch):
    calls = []

    def reset(*args, **kwargs):
        calls.append(1)
        raise requests.ConnectionError("wrapped") from ConnectionResetError("reset")

    registry = ProviderRegistry()
    register_free_providers(registry)
    monkeypatch.setattr(requests, "get", reset)
    req = ProviderRequest("index_daily", ("000300.SH",), DAY, DAY)
    adapter = registry.get("eastmoney.kline.index_daily")
    assert adapter.fetch(req).error
    assert "cooling down" in adapter.fetch(req).error
    assert calls == [1]


def test_gateway_retries_preserve_the_same_instrument_and_dates(monkeypatch):
    calls, sleeps = [], []

    def get(url, params, **kwargs):
        calls.append((url, params.copy()))
        response = requests.Response()
        response.status_code = 502 if len(calls) == 1 else 200
        response._content = b'{"data":{"klines":["2026-12-29,4,4,5,3,200,80000"]}}'
        return response

    registry = ProviderRegistry()
    register_free_providers(registry)
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr("time.sleep", sleeps.append)
    req = ProviderRequest("index_daily", ("000300.SH",), DAY, DAY)
    result = registry.get("eastmoney.kline.index_daily").fetch(req)
    assert result.error is None and result.data.close.item() == 4.0
    assert len(calls) == 2 and calls[0] == calls[1] and sleeps == [1]


def test_shared_kline_budget_spaces_both_adapters_and_rechecks_cooldown(monkeypatch):
    from qdata.providers import _kline

    now = [120.0]
    waits = []

    def sleep(delay):
        waits.append(delay)
        now[0] += delay

    monkeypatch.setattr(_kline, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=sleep))
    registry = ProviderRegistry()
    register_free_providers(registry)
    direct = registry.get("eastmoney.kline.etf_hist").cooldown
    sdk = registry.get("akshare.eastmoney.stock_zh_a_hist").cooldown
    direct.acquire()
    direct.acquire()
    now[0] += 2
    sdk.acquire()
    assert waits == [5, 3]
    assert sdk.rejected(ConnectionResetError())
    import pytest

    with pytest.raises(RuntimeError, match="cooling down"):
        direct.acquire()
    assert waits == [5, 3]
