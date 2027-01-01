"""Offline checks for the direct, SDK, and explicitly labelled public price routes."""

import json
import sys
from datetime import date
from email.utils import formatdate
from http.client import RemoteDisconnected
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from qdata.providers import ProviderRegistry, ProviderResponse, _kline, register_free_providers
from scripts import provider_probe

DAY = date(2026, 12, 31)
ETF = "eastmoney.kline.etf_hist"
INDEX = "eastmoney.kline.index_daily"
STOCK = "akshare.eastmoney.stock_zh_a_hist"


@pytest.fixture()
def clock(monkeypatch):
    now = [1000.0]
    sleeps = []

    def sleep(seconds):
        now[0] += seconds
        sleeps.append(seconds)

    timer = SimpleNamespace(monotonic=lambda: now[0], time=lambda: 2000000000, sleep=sleep)
    monkeypatch.setattr(_kline, "time", timer)
    monkeypatch.setattr(provider_probe, "time", timer)
    return sleeps


def public():
    registry = ProviderRegistry()
    bindings = {b.source_id: b for b in register_free_providers(registry)}
    return registry, bindings, registry.get(ETF).cooldown


def run(registry, bindings, name):
    req = provider_probe.sample(bindings[name], DAY, DAY)
    return provider_probe.check(registry, bindings[name], req)


def reply(status=200, *, retry=None, code="510300", market=1, close="4", day="2026-12-31"):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(
        {"data": {"code": code, "market": market, "klines": [f"{day},4,{close},5,3,200,80000"]}}
    ).encode()
    if retry:
        response.headers["Retry-After"] = retry
    return response


def tencent(request):
    code = {"index_daily": "index_code", "stock_daily": "symbol", "etf_hist": "etf_code"}[request.dataset]
    return ProviderResponse(
        data=pd.DataFrame(
            {
                code: request.instruments,
                "date": DAY,
                "open": 4,
                "high": 5,
                "low": 3,
                "close": 4,
                "adjust": "none",
                "adj_factor": 1.25,
            }
        )
    )


def test_single_pause_resumes_only_interrupted_adjustment_leg(monkeypatch, clock):
    registry, bindings, cooldown = public()
    cooldown.allow_one_wait(360)
    calls = []

    def get(url, params, **kwargs):
        calls.append((url, params.copy()))
        if len(calls) == 2:
            return reply(429, retry="320")
        return reply(close="5" if params["fqt"] == "2" else "4")

    monkeypatch.setattr(requests, "get", get)
    result = run(registry, bindings, ETF)
    assert len(calls) == 3 and calls[1] == calls[2] and calls[0][1]["fqt"] == "0"
    assert calls[1][1]["fqt"] == "2" and clock == [5, 320]
    assert result["status"] == "ok" and result["rejection"] == "rate_limited"
    assert result["cooldown_waited"] == 320 and result["rejected_leg"] == "adjusted"
    assert result["session_valid"] and result["new_rejections"] == 1
    assert not result["cooldown_remaining"] and "actual_source" not in result


def test_remote_disconnect_can_resume_once_but_never_before_deadline(monkeypatch, clock):
    registry, bindings, cooldown = public()
    cooldown.allow_one_wait(360)
    calls = []

    def reset(*args, **kwargs):
        calls.append(1)
        raise requests.ConnectionError("private diagnostic") from RemoteDisconnected("private endpoint")

    monkeypatch.setattr(requests, "get", reset)
    for table in ("etf_hist", "index_daily", "stock_daily"):
        monkeypatch.setattr(registry.get("tencent.quote." + table), "fetch", tencent)
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(stock_zh_a_hist=reset))
    failed = run(registry, bindings, ETF)
    assert "private" not in json.dumps(failed)
    assert failed["rejection"] == "connection_closed" and failed["new_rejections"] == 2
    assert failed["status"] == "fallback" and failed["actual_source"] == "tencent.quote.etf_hist"
    for name in (INDEX, STOCK):
        deferred = run(registry, bindings, name)
        assert deferred["primary_status"] == "cooldown" and deferred["status"] == "fallback"
        assert deferred["new_rejections"] == 0 and deferred["cooldown_remaining"] == 300
    assert len(calls) == 2 and clock == [300]


@pytest.mark.parametrize(
    "status,delay,reason,remaining",
    [
        (403, None, "access_denied", 300),
        (401, None, "access_denied", 300),
        (429, "720", "rate_limited", 720),
        (429, formatdate(2000000900, usegmt=True), "rate_limited", 900),
    ],
)
def test_never_retry_access_denial_or_shorten_server_wait(
    monkeypatch, clock, status, delay, reason, remaining
):
    registry, bindings, cooldown = public()
    cooldown.allow_one_wait(360)
    monkeypatch.setattr(requests, "get", lambda *a, **kw: reply(status, retry=delay))
    monkeypatch.setattr(registry.get("tencent.quote.index_daily"), "fetch", tencent)
    result = run(registry, bindings, INDEX)
    assert result["status"] == "fallback" and not clock
    assert result["rejection"] == reason and result["cooldown_remaining"] == remaining


def test_production_does_not_wait_for_rejection_and_proxy_error_is_distinct(monkeypatch, clock):
    registry, bindings, cooldown = public()
    monkeypatch.setattr(requests, "get", lambda *a, **kw: reply(429))
    monkeypatch.setattr(registry.get("tencent.quote.index_daily"), "fetch", tencent)
    result = run(registry, bindings, INDEX)
    assert result["primary_status"] == "rate_limited" and not clock
    assert cooldown.rejected(requests.exceptions.ProxyError(RemoteDisconnected("private")))
    cooldown.allow_one_wait(360)
    assert cooldown.reason == "proxy_closed" and not cooldown.wait_once() and not clock


def test_akshare_sdk_recovers_with_same_arguments_and_same_budget(monkeypatch, clock):
    registry, bindings, cooldown = public()
    cooldown.allow_one_wait(360)
    args = []

    def api(**params):
        args.append(params.copy())
        if len(args) == 1:
            raise requests.ConnectionError("wrapped") from ConnectionResetError()
        return pd.DataFrame({"日期": [DAY], "开盘": 4, "最高": 5, "最低": 3, "收盘": 4, "成交量": 9})

    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(stock_zh_a_hist=api))
    result = run(registry, bindings, STOCK)
    assert result["status"] == "ok" and result["rejected_leg"] == "sdk"
    assert len(args) == 2 and args[0] == args[1] and clock == [300]
    assert cooldown.rejected(ConnectionResetError()) and not cooldown.wait_once()


@pytest.mark.parametrize("bad", [{"code": "000001"}, {"market": 0}])
def test_wrong_security_is_never_reported_as_native(monkeypatch, clock, bad):
    registry, bindings, _ = public()
    monkeypatch.setattr(requests, "get", lambda *a, **kw: reply(**bad))
    monkeypatch.setattr(registry.get("tencent.quote.etf_hist"), "fetch", tencent)
    result = run(registry, bindings, ETF)
    assert result["status"] == "fallback" and result["actual_source"] == "tencent.quote.etf_hist"


def test_probe_rejects_a_stale_tail_even_when_window_and_contract_pass(monkeypatch, clock):
    registry, bindings, _ = public()
    monkeypatch.setattr(requests, "get", lambda *a, **kw: reply(code="000300", day="2026-12-30"))
    result = run(registry, bindings, INDEX)
    assert result["status"] == "invalid" and result["partition_valid"] and not result["session_valid"]


def test_probe_exit_stays_red_on_fallback_without_exposing_payloads(monkeypatch, clock, capsys, tmp_path):
    registry, bindings, _ = public()
    monkeypatch.setattr(provider_probe, "ProviderRegistry", lambda: registry)
    monkeypatch.setattr(provider_probe, "register_free_providers", lambda r: tuple(bindings.values()))
    monkeypatch.setattr(requests, "get", lambda *a, **kw: reply(429))
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(stock_zh_a_hist=lambda **kw: None))
    for table in ("etf_hist", "index_daily", "stock_daily"):
        monkeypatch.setattr(registry.get("tencent.quote." + table), "fetch", tencent)
    monkeypatch.setattr(
        sys, "argv", ["probe", "eastmoney-kline", DAY.isoformat(), "2026-10-30", "--wait-for-cooldown"]
    )
    monkeypatch.chdir(tmp_path)
    assert provider_probe.main() == 1
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1] == "0/3 passed directly, 3 via fallback, 0 unavailable"
    assert all(json.loads(line)["status"] == "fallback" for line in lines[:3])
    assert not list(tmp_path.iterdir()) and clock == [300, 2, 2]


def test_pending_call_observes_rejection_while_spacing(monkeypatch):
    now = [0.0]
    cooldown = _kline.KlineCooldown()

    def reject_in_flight(seconds):
        now[0] += seconds
        # The rate limiter must not hold its lock while a response is pending.
        assert cooldown._lock.acquire(blocking=False)
        cooldown._lock.release()
        cooldown.rejected(RemoteDisconnected())

    timer = SimpleNamespace(monotonic=lambda: now[0], sleep=reject_in_flight)
    monkeypatch.setattr(_kline, "time", timer)
    cooldown.acquire()
    with pytest.raises(RuntimeError, match="cooling down"):
        cooldown.acquire()


def test_injected_transport_cannot_turn_access_denial_into_data(clock):
    from qdata.providers.eastmoney import EastMoneyMarketProvider
    from qdata.providers.spi import ProviderRequest

    payload = reply().content
    provider = EastMoneyMarketProvider(http_get=lambda *a: (403, payload))
    result = provider.fetch(ProviderRequest("etf_hist", ("510300.SH",), DAY, DAY))
    assert result.error and result.data.empty and provider.cooldown.reason == "access_denied"
    assert not clock


@pytest.mark.parametrize("case", ["recover", "denied", "over_budget", "repeat", "one_only"])
def test_paired_etf_probe_cannot_retry_raw_twice_or_shorten_deadlines(monkeypatch, clock, case):
    registry, bindings, cooldown = public()
    if case == "one_only":
        cooldown.allow_one_wait(360)
    else:
        cooldown.allow_paired_probe()
    legs = []

    def get(url, params, **kwargs):
        legs.append(params["fqt"])
        if len(legs) == 1:
            raise requests.ConnectionError("reset") from RemoteDisconnected()
        if len(legs) == 3:
            if case == "denied":
                return reply(403)
            return reply(429, retry="301" if case == "over_budget" else "300")
        if len(legs) == 4 and case == "repeat":
            return reply(429)
        return reply(close="5" if params["fqt"] == "2" else "4")

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(registry.get("tencent.quote.etf_hist"), "fetch", tencent)
    result = run(registry, bindings, ETF)
    if case in {"recover", "repeat"}:
        assert legs == ["0", "0", "2", "2"] and clock == [300, 5, 300]
        assert result["cooldown_waited"] == 600 and result["waited_legs"] == ["raw", "adjusted"]
    else:
        assert legs == ["0", "0", "2"] and clock == [300, 5]
    assert result["status"] == ("ok" if case == "recover" else "fallback")


def test_adjustment_recovery_is_not_transferable_to_another_request(clock):
    cooldown = _kline.KlineCooldown()
    cooldown.allow_paired_probe()
    pair = object()
    assert cooldown.rejected(RemoteDisconnected(), "raw") and cooldown.wait_once(pair)
    assert cooldown.rejected(RemoteDisconnected(), "adjusted")
    assert not cooldown.wait_once(object())
    assert not cooldown.wait_once()
    assert clock == [300]


def test_duplicate_hfq_close_cannot_fabricate_adjustment_factor(monkeypatch, clock):
    registry, bindings, _ = public()

    def get(url, params, **kwargs):
        response = reply()
        if params["fqt"] == "2":
            payload = response.json()
            payload["data"]["klines"].append("2026-12-31,4,5,5,3,200,80000")
            response._content = json.dumps(payload).encode()
        return response

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(registry.get("tencent.quote.etf_hist"), "fetch", tencent)
    result = run(registry, bindings, ETF)
    assert result["status"] == "fallback" and result["actual_source"] == "tencent.quote.etf_hist"


@pytest.mark.parametrize("group", ["eastmoney-kline", "free"])
def test_direct_probe_waits_for_next_route_without_reissuing_previous_one(monkeypatch, clock, capsys, group):
    registry, bindings, cooldown = public()
    monkeypatch.setattr(provider_probe, "ProviderRegistry", lambda: registry)
    monkeypatch.setattr(
        provider_probe, "register_free_providers", lambda r: (bindings[ETF], bindings[INDEX], bindings[STOCK])
    )
    monkeypatch.setattr(
        sys, "argv", ["probe", group, DAY.isoformat(), "2026-10-30", "--wait-for-cooldown"]
    )
    calls = []

    def check(registry, binding, request):
        cooldown.check()
        calls.append(binding.source_id)
        if binding.source_id != STOCK:
            cooldown.rejected(RemoteDisconnected())
            return {"status": "fallback"}
        return {"status": "ok"}

    monkeypatch.setattr(provider_probe, "check", check)
    assert provider_probe.main() == 1
    assert calls == [ETF, INDEX, STOCK] and clock == [2, 298, 2, 298]
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1] == "1/3 passed directly, 2 via fallback, 0 unavailable"
    assert json.loads(lines[2])["prior_route_wait"] == 298 and cooldown.waited == 0
