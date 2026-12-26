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
