"""Unit tests for qdata.providers.akshare_option_stats and zero-SDK import isolation."""

from __future__ import annotations

import subprocess
import sys
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.providers.akshare_option_stats import (
    AkShareOptionStatsProvider,
    register_akshare_option_stats_provider,
)
from qdata.providers.registry import ProviderRegistry
from qdata.providers.spi import ProviderRequest


def test_import_does_not_leak_akshare_sdk() -> None:
    code = (
        "import sys; "
        "import qdata.providers.akshare_option_stats; "
        "import qdata.providers.akshare_staging; "
        "assert 'akshare' not in sys.modules, 'akshare leaked on import'"
    )
    res = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr


def test_capabilities_and_registration() -> None:
    reg = ProviderRegistry()
    bindings = register_akshare_option_stats_provider(reg)
    assert {b.dataset for b in bindings} == {"option_stats"}
    for b in bindings:
        assert reg.get(b.source_id) is not None


def test_fetch_option_stats_and_unsupported_dataset(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_ak = SimpleNamespace(
        option_daily_stats_sse=lambda date: pd.DataFrame(
            {
                "合约标的代码": ["510050"],
                "合约标的名称": ["50ETF"],
                "合约数量": [104],
                "总成交额": [5.2e8],
                "总成交量": [1200000],
                "认购成交量": [650000],
                "认沽成交量": [550000],
                "认沽/认购": [0.846],
            }
        ),
    )
    monkeypatch.setattr("qdata.providers.akshare_option_stats._ak", lambda: fake_ak)

    prov = AkShareOptionStatsProvider()
    r_opt = prov.fetch(ProviderRequest(dataset="option_stats", end=date(2026, 12, 25)))
    assert r_opt.error is None
    assert len(r_opt.data) == 1
    assert r_opt.data["underlying_code"].iloc[0] == "510050"
    assert r_opt.data["date"].iloc[0] == "2026-12-25"

    r_bad = prov.fetch(ProviderRequest(dataset="unknown_ds"))
    assert r_bad.error is not None


def test_fetch_option_stats_multi_day_range_and_fault_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fake_sse(date: str) -> pd.DataFrame:
        if date == "20261224":
            raise RuntimeError("holiday/empty upstream")
        return pd.DataFrame(
            {
                "合约标的代码": ["510050"],
                "合约标的名称": ["50ETF"],
                "合约数量": [104],
                "总成交额": [5.0e8],
                "总成交量": [1000000],
                "认购成交量": [500000],
                "认沽成交量": [500000],
                "认沽/认购": [1.0],
            }
        )

    monkeypatch.setattr(
        "qdata.providers.akshare_option_stats._ak",
        lambda: SimpleNamespace(option_daily_stats_sse=_fake_sse),
    )
    prov = AkShareOptionStatsProvider()
    resp = prov.fetch(
        ProviderRequest(
            dataset="option_stats",
            start=date(2026, 12, 23),
            end=date(2026, 12, 25),
        )
    )
    assert resp.error and "Partial" in resp.error
    assert sorted(resp.data["date"].tolist()) == ["2026-12-23", "2026-12-25"]
    assert "20261224" in resp.metadata["failed_dates"]


def test_register_etf_macro_providers_includes_option_stats() -> None:
    from qdata.providers.registry import register_etf_macro_providers

    reg = ProviderRegistry()
    bindings = register_etf_macro_providers(reg, tushare_token="dummy")
    assert "option_stats" in {b.dataset for b in bindings}
    assert reg.get("akshare.option.option_stats") is not None
