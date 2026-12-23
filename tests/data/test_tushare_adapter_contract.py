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
    from qdata.data.adapter_discovery import discover_adapters
    from qdata.data.router import AutoDataSource

    discover_adapters()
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


def test_all_tushare_implemented_tables_bound_and_routed(monkeypatch):
    """Framework contract: every TableDef implemented on TushareDataSource must be
    bound in SOURCE_SPEC, wrapped on AutoDataSource (not inherited stub), and
    routed to ['tushare'] — never falling back to deleted ['akshare'].
    """
    from qdata.data._registry import (
        AutoRegistry,
        _is_trivial_not_implemented,
        _method_for_table,
    )
    from qdata.data.abstract_data_source import AbstractDataSource
    from qdata.data.adapter_discovery import discover_adapters
    from qdata.data.router import AutoDataSource

    monkeypatch.setenv("QDATA_TUSHARE_TOKEN", "dummy_token")
    monkeypatch.setenv("QDATA_ALLOWED_SOURCES", "tushare")
    discover_adapters()
    snap = AutoRegistry.get().build()
    ds = AutoDataSource()
    assert ds._priority, "AutoDataSource._priority must be populated on first init"

    ts_impls = {
        k
        for k, v in vars(TushareDataSource).items()
        if callable(v) and not _is_trivial_not_implemented(v)
    }
    unbound = []
    unrouted = []
    stubbed = []
    for tname, td in sorted(AutoRegistry.get()._tables.items()):
        pm = _method_for_table(td)
        if pm not in ts_impls:
            continue
        if pm not in snap.method_priority:
            unbound.append((tname, pm))
        if getattr(AutoDataSource, pm, None) is getattr(AbstractDataSource, pm, object()):
            stubbed.append((tname, pm))
        srcs = ds._get_sources_for_method(pm, td.route_category or "daily")
        if srcs != ["tushare"]:
            unrouted.append((tname, pm, srcs))

    assert not unbound, f"Implemented tables missing SOURCE_SPEC binding: {unbound}"
    assert not stubbed, f"Implemented tables not wrapped on AutoDataSource: {stubbed}"
    assert not unrouted, f"Implemented tables not routed to ['tushare']: {unrouted}"
    assert "akshare" not in ds._get_sources_for_method("nonexistent_method", "unknown")


def test_auto_data_source_preserves_method_signatures_and_macro_auto_handler(
    monkeypatch, tmp_path
):
    """Framework contract: AutoDataSource wrappers preserve AbstractDataSource
    signatures so DataFetcher._auto_handler calls macro methods once (no symbol loop).
    """
    import inspect

    from qdata.data.router import AutoDataSource
    from qdata.data_download.fetcher import DataFetcher, FetchContext

    cpi_sig = inspect.signature(AutoDataSource.get_cpi_data)
    assert "symbol" not in cpi_sig.parameters
    assert "start_date" in cpi_sig.parameters

    daily_sig = inspect.signature(AutoDataSource.get_stock_daily)
    assert "symbol" in daily_sig.parameters

    monkeypatch.setenv("QDATA_TUSHARE_TOKEN", "dummy_token")
    monkeypatch.setenv("QDATA_ALLOWED_SOURCES", "tushare")
    fetcher = DataFetcher(base_dir=str(tmp_path))

    calls: list[dict] = []

    def _fake_cpi(start_date=None, end_date=None):
        calls.append({"start_date": start_date, "end_date": end_date})
        return pd.DataFrame()

    monkeypatch.setattr(fetcher._ds, "get_cpi_data", _fake_cpi)
    handler = fetcher._get_handler("cpi_data")
    assert handler is not None
    ctx = FetchContext(
        symbols=["000001.SZ", "600519.SH"],
        start_date=pd.Timestamp("2026-01-01").to_pydatetime(),
        end_date=pd.Timestamp("2026-12-18").to_pydatetime(),
        force=True,
    )
    handler(fetcher, ctx)
    assert len(calls) == 1


def test_tushare_bulk_daily_hfq_fails_fast_and_normalizes_symbols(monkeypatch):
    """hfq must never silently return raw OHLC on adj_factor failure, and
    symbol lookup must normalize bare/lowercase symbols.
    """
    import pytest

    source = TushareDataSource()

    class _FailingPro:
        def adj_factor(self, **kwargs):
            raise RuntimeError("tushare rate limit")

    source._pro = _FailingPro()
    raw_daily = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": ["20261218"],
            "open": [10.0],
            "high": [10.5],
            "low": [9.8],
            "close": [10.2],
            "vol": [1000.0],
            "amount": [102.0],
            "pct_chg": [2.0],
        }
    )
    with pytest.raises(RuntimeError):
        source._process_batch_daily(raw_daily, ["000001.SZ"], "2026-12-18", adjust="hfq")

    # Symbol normalization: lowercase and bare code both match 000001.SZ
    res = source._process_batch_daily(
        raw_daily, ["000001.sz", "000001"], "2026-12-18", adjust="none"
    )
    assert set(res.keys()) == {"000001.sz", "000001"}


def test_tushare_limit_price_and_index_daily_basic(monkeypatch):
    """Verify newly implemented get_limit_price and get_index_daily_basic contracts."""
    source = TushareDataSource()
    monkeypatch.setattr(source, "_ensure_pro", lambda: None)

    def _fake_call(api_name, **kwargs):
        if api_name == "stk_limit":
            return pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": ["20261218"],
                    "up_limit": [11.0],
                    "down_limit": [9.0],
                }
            )
        if api_name == "index_dailybasic":
            return pd.DataFrame(
                {
                    "ts_code": ["000300.SH"],
                    "trade_date": ["20261218"],
                    "pe": [12.5],
                    "pb": [1.4],
                    "total_mv": [5e12],
                    "float_mv": [4e12],
                    "turnover_rate": [0.55],
                }
            )
        raise AssertionError(f"unexpected api {api_name}")

    monkeypatch.setattr(source, "_call_pro_with_retry", _fake_call)

    lp = source.get_limit_price("000001.SZ", "2026-12-18", "2026-12-18")
    assert list(lp.columns) == [
        "symbol",
        "date",
        "limit_up_price",
        "limit_down_price",
        "_source",
    ]
    assert lp.iloc[0]["limit_up_price"] == 11.0

    idb = source.get_index_daily_basic("000300.SH", "2026-12-18", "2026-12-18")
    assert list(idb.columns) == [
        "index_code",
        "date",
        "pe",
        "pb",
        "total_mv",
        "float_mv",
        "turnover_rate",
        "volume_ratio",
    ]
    assert idb.iloc[0]["pe"] == 12.5


def test_fetcher_fetch_accepts_symbols_none(monkeypatch, tmp_path):
    """DataFetcher.fetch(symbols=None, ...) must resolve default symbols safely."""
    from qdata.data_download.fetcher import DataFetcher

    monkeypatch.setenv("QDATA_TUSHARE_TOKEN", "dummy_token")
    monkeypatch.setenv("QDATA_ALLOWED_SOURCES", "tushare")
    fetcher = DataFetcher(base_dir=str(tmp_path))
    monkeypatch.setattr(fetcher, "_load_full_symbols", lambda: ["000001.SZ"])
    assert fetcher.fetch(symbols=None, start_date="2026-12-18", end_date="2026-12-18", tables=[]) is True
