from __future__ import annotations

import pandas as pd

from qdata.data.tushare_adapter import TushareDataSource


def test_tushare_valuation_converts_turnover_to_ratio(monkeypatch):
    source = TushareDataSource()
    raw = pd.DataFrame(
        {
            "trade_date": ["2025-01-02"],
            "pe": [10.0],
            "pe_ttm": [9.0],
            "pb": [1.2],
            "ps": [2.0],
            "ps_ttm": [1.9],
            "total_mv": [100.0],
            "circ_mv": [80.0],
            "turnover_rate": [1.23],
            "dv_ratio": [2.0],
            "dv_ttm": [2.1],
        }
    )
    monkeypatch.setattr(source, "_ensure_pro", lambda: None)
    monkeypatch.setattr(source, "_call_pro_with_retry", lambda *args, **kwargs: raw)

    result = source.get_valuation("000001.SZ")

    assert result.loc[pd.Timestamp("2025-01-02"), "turnover_ratio"] == 0.0123


def test_tushare_extra_declares_six():
    """tushare==1.4.30 imports `six` unconditionally; declare it explicitly."""
    import pathlib

    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python 3.10
        import tomli as tomllib

    pyproject = pathlib.Path(__file__).resolve().parents[2] / "pyproject.toml"
    extras = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"][
        "optional-dependencies"
    ]
    assert any(spec.startswith("six") for spec in extras["tushare"])
    assert any(spec.startswith("six") for spec in extras["all-sources"])


def test_auto_data_source_routes_get_adj_factor():
    """adj_factor must be wired into router _ROUTER_CATEGORY and tushare SOURCE_SPEC."""
    from qdata.data._registry import AutoRegistry
    from qdata.data.abstract_data_source import AbstractDataSource
    from qdata.data.router import AutoDataSource

    assert AutoDataSource.get_adj_factor is not AbstractDataSource.get_adj_factor
    snap = AutoRegistry.get().build()
    assert "tushare" in snap.method_priority.get("get_adj_factor", [])


def test_tushare_bulk_adj_factor_and_daily_grouping(monkeypatch):
    source = TushareDataSource()
    calls: list[dict] = []

    class _FakePro:
        def adj_factor(self, **kwargs):
            calls.append(kwargs)
            return pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "600519.SH", "300750.SZ"],
                    "trade_date": ["20261218", "20261218", "20261218"],
                    "adj_factor": [1.5, 2.5, 3.5],
                }
            )

    source._pro = _FakePro()
    monkeypatch.setattr(source, "_ensure_pro", lambda: None)

    adj_res = source.get_adj_factor(
        ["000001.SZ", "600519.SH", "999999.SH"],
        start_date="2026-12-18",
        end_date="2026-12-18",
    )
    assert len(calls) == 1
    assert calls[0] == {"trade_date": "20261218"}
    assert set(adj_res.keys()) == {"000001.SZ", "600519.SH"}
    assert adj_res["000001.SZ"].loc[pd.Timestamp("2026-12-18"), "adj_factor"] == 1.5
    assert "symbol" not in adj_res["000001.SZ"].columns

    raw_daily = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "600519.SH"],
            "trade_date": ["20261218", "20261218"],
            "open": [10.0, 1500.0],
            "high": [10.5, 1520.0],
            "low": [9.8, 1490.0],
            "close": [10.2, 1510.0],
            "vol": [1000.0, 200.0],
            "amount": [102.0, 3020.0],
            "pct_chg": [2.0, 1.0],
        }
    )
    daily_res = source._process_batch_daily(
        raw_daily, ["000001.SZ", "999999.SH"], "2026-12-18", adjust="none"
    )
    assert set(daily_res.keys()) == {"000001.SZ"}
    row = daily_res["000001.SZ"].loc[pd.Timestamp("2026-12-18")]
    assert row["volume"] == 100000.0
    assert row["amount"] == 102000.0
