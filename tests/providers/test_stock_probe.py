"""Exercise native-only stock probes and optional spacing on a fake clock."""

import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import requests
import yaml

from qdata.providers import _kline
from scripts import provider_probe

DAY = date(2026, 12, 31)
STOCK = "akshare.eastmoney.stock_zh_a_hist"


@pytest.fixture()
def timer(monkeypatch):
    now = [0.0]

    def sleep(delay):
        now[0] += delay

    clock = SimpleNamespace(monotonic=lambda: now[0], sleep=sleep)
    monkeypatch.setattr(_kline, "time", clock)
    monkeypatch.setattr(provider_probe, "time", clock)
    monkeypatch.setattr(provider_probe.logging, "disable", lambda *_: None)
    monkeypatch.setattr(requests, "get", lambda *_a, **_k: pytest.fail("unexpected host"))
    return clock


def run(monkeypatch, capsys, group, sdk, *, wait=True):
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace(stock_zh_a_hist_em=sdk))
    args = ["probe", group, DAY.isoformat(), "2026-10-30"]
    if wait:
        args.append("--wait-for-cooldown")
    monkeypatch.setattr(sys, "argv", args)
    status = provider_probe.main()
    output = capsys.readouterr().out
    assert "private" not in output
    *items, summary = output.splitlines()
    return status, [json.loads(line) for line in items], summary


def bar(day=DAY):
    return pd.DataFrame(
        {"日期": [day], "股票代码": "600519", "开盘": 4, "最高": 5, "最低": 3, "收盘": 4, "成交量": 9}
    )


@pytest.mark.parametrize("case", ["ok", "stale", "invalid", "rate_limit", "retry_after", "denied", "recover"])
def test_standalone_calls_only_real_sdk_route(monkeypatch, capsys, timer, case):
    monkeypatch.setattr(
        provider_probe, "register_free_providers", lambda *_: pytest.fail("no alternate registrations")
    )
    calls = []

    class Push2RateLimitError(requests.ConnectionError):
        pass

    def sdk(**kwargs):
        calls.append((timer.monotonic(), kwargs))
        if case == "rate_limit" or (case == "recover" and len(calls) == 1):
            raise Push2RateLimitError("private message")
        if case in {"retry_after", "denied"}:
            response = requests.Response()
            response.status_code = 429 if case == "retry_after" else 403
            response.headers["Retry-After"] = "700"
            raise requests.HTTPError("private message", response=response)
        if case == "stale":
            return bar(date(2026, 12, 30))
        if case == "invalid":
            return bar().assign(最高=2)
        return bar()

    status, results, summary = run(monkeypatch, capsys, "eastmoney-stock", sdk)
    assert len(results) == 1 and "0 via fallback" in summary
    result = results[0]
    assert result["source"] == STOCK and "actual_source" not in result
    assert [t for t, _ in calls] == ([0, 300] if case in {"rate_limit", "recover"} else [0])
    for _, params in calls:
        assert params == {
            "symbol": "600519",
            "period": "daily",
            "adjust": "",
            "start_date": "20261202",
            "end_date": "20261231",
        }
    if case in {"ok", "recover"}:
        assert status == 0 and result["status"] == "ok" and result["session_valid"]
    else:
        assert status == 1 and result["status"] in {"fetch_failed", "invalid"}
    if case in {"rate_limit", "recover"}:
        assert result["cooldown_waited"] == 300 and result["waited_legs"] == ["sdk"]
        assert result["new_rejections"] == (2 if case == "rate_limit" else 1)
    if case in {"denied", "retry_after"}:
        assert result["cooldown_remaining"] == 700 and result["cooldown_waited"] == 0


@pytest.mark.parametrize("group,wait", [("eastmoney-kline", True), ("free", True), ("free", False)])
def test_combined_probe_spaces_sdk_after_last_direct_success(monkeypatch, capsys, timer, group, wait):
    calls = []
    register = provider_probe.register_free_providers

    def public(registry):
        return tuple(b for b in register(registry) if b.source_id in _kline.ROUTES)

    def direct(url, params, **kw):
        code = params["secid"].split(".")[1]
        calls.append((code, timer.monotonic()))
        data = {"code": code, "market": 1, "klines": ["2026-12-31,4,4,5,3,200,80000"]}
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"data": data}).encode()
        return response

    def sdk(**kwargs):
        calls.append((kwargs["symbol"], timer.monotonic()))
        return bar()

    monkeypatch.setattr(provider_probe, "register_free_providers", public)
    monkeypatch.setattr(requests, "get", direct)
    status, results, _ = run(monkeypatch, capsys, group, sdk, wait=wait)
    assert status == 0 and all(result["status"] == "ok" for result in results)
    gap = 300 if wait else 5
    assert calls == [("510300", 0), ("510300", gap), ("000300", 2 * gap), ("600519", 3 * gap)]
    assert results[-1].get("sdk_spacing_wait", 0) == (298 if wait else 0)
    assert "cooldown_waited" not in results[-1]


def test_stock_probe_workflow_is_public_and_read_only():
    path = Path(__file__).parents[2] / ".github/workflows/provider-probe.yml"
    workflow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
    choices = workflow["on"]["workflow_dispatch"]["inputs"]["source"]["options"]
    assert "eastmoney-stock" in choices and workflow["permissions"] == {"contents": "read"}
    steps = [s for s in workflow["jobs"]["probe"]["steps"] if "eastmoney-stock" in s.get("if", "")]
    assert len(steps) == 2 and ".[akshare]" in steps[0]["run"]
    assert "--wait-for-cooldown" in steps[1]["run"] and "secrets." not in str(steps)
