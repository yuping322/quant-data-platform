"""Tests for additive ETF/Macro/Orthogonal schemas, providers, and PIT Bundle exporter."""

from __future__ import annotations

import json
import math
import sys
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from qdata.cli.main import main as cli_main
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.export.etf_bundle import (
    build_historical_pit_bundle,
    export_etf_pit_bundle,
    sync_macro_datasets_to_bundle,
    sync_orthogonal_datasets_to_bundle,
    update_etf_pit_bundle,
    verify_etf_bundle_manifest,
)
from qdata.providers import (
    EastMoneyMarketProvider,
    MacroFreeProvider,
    ProviderRegistry,
    ProviderRequest,
    TencentQuoteProvider,
    TushareETFProvider,
    TushareHTTPClient,
    register_etf_macro_providers,
)
from qdata.providers.macro import (
    expand_monthly_valuation_to_daily,
    normalize_usdcny_frame,
    parse_bond_zh_us_rate,
    select_pe_ttm_column,
)
from qdata.providers.tushare_etf import match_option_underlying, solve_bs_iv


def test_additive_schemas_and_contracts_registered():
    assert len(DEFAULT_CONTRACTS) == 115

    etf_hist = DEFAULT_CONTRACTS.get("etf_hist")
    assert etf_hist.primary_key == ("etf_code", "date")
    assert "adj_factor" in etf_hist.field_names
    assert etf_hist.adjustment_policy.factor_dataset == "adj_factor"

    fund_nav = DEFAULT_CONTRACTS.get("fund_nav")
    assert fund_nav.primary_key == ("fund_code", "date")
    assert {"iopv", "ann_date"} <= set(fund_nav.field_names)
    assert fund_nav.time_semantics.available_at_field == "ann_date"

    idx_val = DEFAULT_CONTRACTS.get("index_valuation")
    assert idx_val.primary_key == ("index_code", "date")
    assert {"pe_ttm", "pb_mrq"} <= set(idx_val.field_names)

    for name in ("etf_share_flow", "etf_nav_premium", "etf_option_iv_surface"):
        c = DEFAULT_CONTRACTS.get(name)
        assert c.name == name


def test_zero_sdk_read_path_invariant():
    import subprocess

    code = (
        "import sys; "
        "import qdata.contracts, qdata.providers.macro, qdata.providers.tushare_etf, "
        "qdata.export.etf_bundle; "
        "bad = [m for m in ('akshare', 'tushare', 'baostock', 'etf_strategy_admission') "
        "if m in sys.modules]; "
        "assert not bad, f'SDK leaked: {bad}'"
    )
    res = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr


def test_provider_registry_registers_etf_macro_and_tushare():
    reg = ProviderRegistry()
    bindings = register_etf_macro_providers(reg, tushare_token="dummy")
    ids = {b.source_id for b in bindings}
    assert {
        "tencent.quote.etf_hist",
        "tencent.quote.index_daily",
        "eastmoney.kline.etf_hist",
        "eastmoney.fund.fund_nav",
        "akshare.chinabond.bond_yield",
        "fred.csv.currency_exchange_rate",
        "tushare.fund_share.etf_share_flow",
        "tushare.fund_nav.etf_nav_premium",
        "tushare.opt_daily.etf_option_iv_surface",
    } <= ids


def test_tencent_etf_hist_raw_with_adj_factor_and_index():
    def fake_get(url: str, params: dict[str, Any] | None) -> tuple[int, bytes]:
        param = (params or {}).get("param", "")
        if "sh510300" in param:
            if param.endswith(",hfq"):
                payload = {
                    "data": {
                        "sh510300": {
                            "hfqday": [
                                ["2026-01-05", "4.40", "4.50", "4.55", "4.35", "1000"],
                                ["2026-01-06", "4.50", "4.60", "4.65", "4.45", "1200"],
                            ]
                        }
                    }
                }
            else:
                payload = {
                    "data": {
                        "sh510300": {
                            "day": [
                                ["2026-01-05", "3.52", "3.60", "3.64", "3.48", "1000"],
                                ["2026-01-06", "3.60", "3.68", "3.72", "3.56", "1200"],
                            ]
                        }
                    }
                }
            return 200, json.dumps(payload).encode("utf-8")
        if "sh000300" in param:
            payload = {
                "data": {
                    "sh000300": {
                        "day": [
                            ["2026-01-05", "3900", "3950", "3960", "3890", "50000"],
                            ["2026-01-06", "3950", "4000", "4010", "3940", "55000"],
                        ]
                    }
                }
            }
            return 200, json.dumps(payload).encode("utf-8")
        return 404, b"{}"

    prov = TencentQuoteProvider(http_get=fake_get)
    resp = prov.fetch(
        ProviderRequest(
            dataset="etf_hist",
            instruments=("510300.SH",),
            start=date(2026, 1, 1),
            end=date(2026, 1, 10),
        )
    )
    assert resp.error is None
    df = resp.data
    assert len(df) == 2
    assert df["adj_factor"].iloc[0] == pytest.approx(4.50 / 3.60, rel=1e-6)

    idx_resp = prov.fetch(
        ProviderRequest(
            dataset="index_daily",
            instruments=("000300.SH",),
            start=date(2026, 1, 1),
            end=date(2026, 1, 10),
        )
    )
    assert idx_resp.error is None
    assert len(idx_resp.data) == 2


def test_macro_fx_normalization_and_fred_failover():
    # Per-100-USD normalization + outlier filtering
    raw = pd.DataFrame(
        {
            "日期": ["2026-01-05", "2026-01-06", "2026-01-07"],
            "美元": [718.50, 719.20, 9999.0],
        }
    )
    norm = normalize_usdcny_frame(raw)
    assert len(norm) == 2
    assert norm["usd_cny"].iloc[0] == pytest.approx(7.185, rel=1e-6)

    # FRED DEXCHUS zero-dependency CSV fetch
    fred_csv = "observation_date,DEXCHUS\n2026-01-05,7.2100\n2026-01-06,.\n2026-01-07,7.2250\n"
    prov = MacroFreeProvider(http_get=lambda url, params: (200, fred_csv.encode("utf-8")))
    resp = prov.fetch(
        ProviderRequest(
            dataset="currency_exchange_rate",
            start=date(2026, 1, 1),
            parameters={"fx_source": "fred"},
        )
    )
    assert resp.error is None
    assert len(resp.data) == 2
    assert resp.data["usd_cny"].iloc[1] == pytest.approx(7.225)

    # PE column selection & bond yield parser
    assert select_pe_ttm_column(["日期", "滚动市盈率", "静态市盈率"]) == "滚动市盈率"
    by_raw = pd.DataFrame(
        {"日期": ["2026-01-05"], "中国国债收益率10年": [1.65], "美国国债收益率10年": [4.55]}
    )
    by_parsed = parse_bond_zh_us_rate(by_raw)
    assert by_parsed["yield_cn_10y"].iloc[0] == pytest.approx(1.65)
    assert by_parsed["yield_us_10y"].iloc[0] == pytest.approx(4.55)

    # Causal monthly-to-daily valuation expansion
    val_df = pd.DataFrame(
        {
            "trade_date": ["2026-01-05", "2026-02-05"],
            "index_code": ["000300.SH", "000300.SH"],
            "pe_ttm": [12.0, 12.5],
        }
    )
    px_df = pd.DataFrame(
        {
            "trade_date": ["2026-01-05", "2026-01-12", "2026-01-19", "2026-02-05"],
            "security_code": ["510300.SH"] * 4,
            "close": [3.60, 3.78, 3.96, 4.00],
        }
    )
    expanded = expand_monthly_valuation_to_daily(val_df, px_df)
    assert len(expanded) == 4
    # On 2026-01-12: close rose 5% (3.78 / 3.60), so implied PE_TTM rises 5% to 12.6
    assert expanded.loc[expanded["trade_date"] == pd.Timestamp("2026-01-12"), "pe_ttm"].iloc[
        0
    ] == pytest.approx(12.6, rel=1e-6)


def test_tushare_orthogonal_and_bs_iv():
    # Exact BS IV round-trip
    from qdata.providers.tushare_etf import _bs_price

    true_iv = 0.24
    c_px = _bs_price(4.0, 4.0, 30 / 365.0, 0.02, true_iv, is_call=True)
    solved = solve_bs_iv(c_px, 4.0, 4.0, 30 / 365.0, 0.02, is_call=True)
    assert solved is not None and math.isclose(solved, true_iv, rel_tol=1e-3)
    assert match_option_underlying("300ETF购1月4000", "SSE") == "510300.SH"
    assert match_option_underlying("300ETF沽1月4000", "SZSE") == "159919.SZ"

    def fake_post(url: str, payload: dict[str, Any]) -> tuple[int, bytes]:
        api = payload["api_name"]
        if api == "fund_share":
            body = {
                "code": 0,
                "data": {
                    "fields": ["ts_code", "trade_date", "fd_share"],
                    "items": [["510300.SH", "20260105", 500000.0]],
                },
            }
        elif api == "fund_nav":
            body = {
                "code": 0,
                "data": {
                    "fields": ["ts_code", "ann_date", "nav_date", "unit_nav", "accum_nav"],
                    "items": [["510300.SH", "20260106", "20260105", 3.58, 4.10]],
                },
            }
        else:
            body = {"code": 0, "data": {"fields": [], "items": []}}
        return 200, json.dumps(body).encode("utf-8")

    client = TushareHTTPClient(token="test", http_post=fake_post)
    prov = TushareETFProvider(client=client)

    sf = prov.fetch(
        ProviderRequest(dataset="etf_share_flow", instruments=("510300.SH",), start=date(2026, 1, 1))
    )
    assert sf.error is None and len(sf.data) == 1

    prices = pd.DataFrame({"trade_date": ["2026-01-05"], "security_code": ["510300.SH"], "close": [3.60]})
    np_resp = prov.fetch(
        ProviderRequest(
            dataset="etf_nav_premium",
            instruments=("510300.SH",),
            start=date(2026, 1, 1),
            parameters={"existing_prices": prices},
        )
    )
    assert np_resp.error is None
    assert np_resp.data["premium_rate"].iloc[0] == pytest.approx(3.60 / 3.58 - 1.0, rel=1e-6)


def test_end_to_end_pit_bundle_export_update_sync_and_cli(tmp_path: Path):
    def fake_tc_get(url: str, params: dict[str, Any] | None) -> tuple[int, bytes]:
        param = (params or {}).get("param", "")
        if "sh510300" in param:
            key = "hfqday" if param.endswith(",hfq") else "day"
            mult = 1.25 if key == "hfqday" else 1.0
            payload = {
                "data": {
                    "sh510300": {
                        key: [
                            [
                                "2026-01-05",
                                str(3.5 * mult),
                                str(3.6 * mult),
                                str(3.65 * mult),
                                str(3.48 * mult),
                                "1000",
                            ],
                            [
                                "2026-01-06",
                                str(3.6 * mult),
                                str(3.68 * mult),
                                str(3.72 * mult),
                                str(3.56 * mult),
                                "1200",
                            ],
                        ]
                    }
                }
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "sh000300" in param:
            payload = {
                "data": {
                    "sh000300": {
                        "day": [
                            ["2026-01-05", "3900", "3950", "3960", "3890", "50000"],
                            ["2026-01-06", "3950", "4000", "4010", "3940", "55000"],
                        ]
                    }
                }
            }
            return 200, json.dumps(payload).encode("utf-8")
        return 404, b"{}"

    tc = TencentQuoteProvider(http_get=fake_tc_get)
    em = EastMoneyMarketProvider(http_get=lambda u, p: (200, b"{}"))

    b1 = tmp_path / "bundle_2026-01-06"
    export_etf_pit_bundle(
        b1,
        symbols=["510300.SH"],
        start="2026-01-05",
        end="2026-01-06",
        skip_nav=True,
        tencent_provider=tc,
        eastmoney_provider=em,
    )
    receipt = verify_etf_bundle_manifest(b1)
    assert receipt["ok"] is True

    # Sync FRED FX into bundle
    fred_csv = "observation_date,DEXCHUS\n2026-01-05,7.2100\n2026-01-06,7.2200\n"
    macro_prov = MacroFreeProvider(http_get=lambda u, p: (200, fred_csv.encode("utf-8")))
    written = sync_macro_datasets_to_bundle(
        b1,
        start_date="2026-01-01",
        fx_only=True,
        fx_source="fred",
        macro_provider=macro_prov,
    )
    assert written == {"macro_fx_usdcny": 2}
    assert verify_etf_bundle_manifest(b1)["ok"] is True

    # Sync orthogonal share flow into bundle
    def fake_ts_post(url: str, payload: dict[str, Any]) -> tuple[int, bytes]:
        if payload["api_name"] == "fund_share":
            return 200, json.dumps(
                {
                    "code": 0,
                    "data": {
                        "fields": ["ts_code", "trade_date", "fd_share"],
                        "items": [["510300.SH", "20260105", 500000.0]],
                    },
                }
            ).encode("utf-8")
        return 200, json.dumps({"code": 0, "data": {"fields": [], "items": []}}).encode("utf-8")

    ts_prov = TushareETFProvider(client=TushareHTTPClient(token="t", http_post=fake_ts_post))
    ortho = sync_orthogonal_datasets_to_bundle(
        b1,
        start_date="2026-01-01",
        end_date="2026-01-06",
        skip_options=True,
        tushare_provider=ts_prov,
    )
    assert ortho == {"etf_share_flow": 1}
    assert verify_etf_bundle_manifest(b1)["ok"] is True

    # Incremental update carries forward macro_fx_usdcny & etf_share_flow + pointer no-regress
    ptr = tmp_path / "pointer.txt"
    b2 = update_etf_pit_bundle(
        b1,
        tmp_path / "out",
        "2026-01-07",
        pointer=ptr,
        tencent_provider=tc,
        eastmoney_provider=em,
    )
    assert (b2 / "macro_fx_usdcny.parquet").exists()
    assert (b2 / "etf_share_flow.parquet").exists()
    assert verify_etf_bundle_manifest(b2)["ok"] is True
    assert ptr.read_text(encoding="utf-8").strip() == str(b2)

    # Pointer no-regress: updating to older date must NOT overwrite pointer
    update_etf_pit_bundle(
        b1,
        tmp_path / "out",
        "2026-01-04",
        pointer=ptr,
        tencent_provider=tc,
        eastmoney_provider=em,
    )
    assert ptr.read_text(encoding="utf-8").strip() == str(b2)

    # Historical PIT bundle reconstruction
    hist = tmp_path / "historical_pit"
    build_historical_pit_bundle(b2, hist)
    assert verify_etf_bundle_manifest(hist)["ok"] is True

    # CLI verify exit code 0
    assert cli_main(["export-etf-bundle", "verify", "--root", str(hist)]) == 0
