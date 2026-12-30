"""Unit & integration tests for free zero-SDK qdata providers (Tencent, EastMoney F10, Sina F10)."""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from qdata.api import DataQuery, open_client
from qdata.ingestion import IngestionService
from qdata.providers import (
    EM_BALANCE_BINDING,
    EM_CASHFLOW_BINDING,
    EM_INCOME_BINDING,
    SINA_BALANCE_BINDING,
    SINA_CASHFLOW_BINDING,
    SINA_DAILY_BINDING,
    SINA_INCOME_BINDING,
    TENCENT_DAILY_BINDING,
    TENCENT_VALUATION_BINDING,
    EastMoneyF10Provider,
    ProviderRegistry,
    ProviderRequest,
    SinaF10Provider,
    TencentQuoteProvider,
    legacy_bindings,
    register_free_providers,
)


def _sample_tencent_qt() -> bytes:
    fields = [""] * 55
    fields[1] = "山煤国际"
    fields[2] = "600546"
    fields[3] = "11.22"
    fields[4] = "11.19"
    fields[30] = "20261223161449"
    fields[38] = "0.78"
    fields[39] = "13.52"
    fields[44] = "222.43"
    fields[45] = "222.43"
    fields[46] = "1.30"
    payload = f'v_sh600546="{"~".join(fields)}";'
    return payload.encode("gbk")


def _sample_tencent_kline() -> bytes:
    payload = {
        "code": 0,
        "data": {
            "sh600546": {
                "day": [
                    ["2026-12-22", "11.10", "11.19", "11.25", "11.05", "120000"],
                    ["2026-12-23", "11.21", "11.22", "11.38", "11.19", "154256"],
                ]
            }
        },
    }
    return json.dumps(payload).encode("utf-8")


def test_tencent_quote_and_daily_parsing() -> None:
    def fake_get(url: str, params: dict | None) -> tuple[int, bytes]:
        if "qt.gtimg.cn" in url:
            return 200, _sample_tencent_qt()
        return 200, _sample_tencent_kline()

    prov = TencentQuoteProvider(http_get=fake_get)
    val_resp = prov.fetch(
        ProviderRequest(dataset="stock_valuation", instruments=("600546.SH",), end=date(2026, 12, 23))
    )
    assert val_resp.error is None
    df_val = val_resp.data
    assert len(df_val) == 1
    assert df_val.loc[0, "symbol"] == "600546.SH"
    assert df_val.loc[0, "market_cap"] == 222.43e8
    assert df_val.loc[0, "pe_ttm"] == 13.52
    assert df_val.loc[0, "pb_ratio"] == 1.30
    assert df_val.loc[0, "date"] == date(2026, 12, 23)

    daily_resp = prov.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("600546.SH",),
            start=date(2026, 12, 22),
            end=date(2026, 12, 23),
        )
    )
    assert daily_resp.error is None
    df_day = daily_resp.data
    assert len(df_day) == 2
    assert df_day.loc[1, "close"] == 11.22
    assert df_day.loc[1, "volume"] == 15425600.0
    assert df_day.loc[1, "adjust"] == "none"


def test_eastmoney_f10_pit_and_evr_fields() -> None:
    def fake_json(url: str, params: dict) -> tuple[int, dict]:
        rn = params["reportName"]
        if rn == "RPT_F10_FINANCE_GINCOME":
            return 200, {
                "result": {
                    "data": [
                        {
                            "REPORT_DATE": "2025-12-31 00:00:00",
                            "NOTICE_DATE": "2026-04-20 00:00:00",
                            "TOTAL_OPERATE_INCOME": 300e8,
                            "OPERATE_PROFIT": 50e8,
                            "PARENT_NETPROFIT": 32e8,
                            "DEDUCT_PARENT_NETPROFIT": 31e8,
                            "FE_INTEREST_INCOME": -1.2e8,
                            "FE_INTEREST_EXPENSE": 2.5e8,
                        }
                    ]
                }
            }
        if rn == "RPT_F10_FINANCE_GBALANCE":
            return 200, {
                "result": {
                    "data": [
                        {
                            "REPORT_DATE": "2025-12-31 00:00:00",
                            "NOTICE_DATE": "2026-04-20 00:00:00",
                            "MONETARYFUNDS": 75e8,
                            "NONCURRENT_LIAB_1YEAR": 15.5e8,
                            "TOTAL_OTHER_RECE": 2.2e8,
                            "NOTE_PAYABLE": 4.0e8,
                            "TOTAL_ASSETS": 400e8,
                            "TOTAL_LIABILITIES": 200e8,
                            "TOTAL_PARENT_EQUITY": 170e8,
                        }
                    ]
                }
            }
        return 200, {
            "result": {
                "data": [
                    {
                        "REPORT_DATE": "2025-12-31 00:00:00",
                        "NOTICE_DATE": "2026-04-20 00:00:00",
                        "NETCASH_OPERATE": 48e8,
                        "CONSTRUCT_LONG_ASSET": 10e8,
                        "END_CCE": 47.5e8,
                        "ASSIGN_DIVIDEND_PORFIT": 12e8,
                    }
                ]
            }
        }

    prov = EastMoneyF10Provider(http_get_json=fake_json)
    inc = prov.fetch(ProviderRequest(dataset="financial_income", instruments=("600546.SH",)))
    bal = prov.fetch(ProviderRequest(dataset="financial_balance", instruments=("600546.SH",)))
    cf = prov.fetch(ProviderRequest(dataset="financial_cashflow", instruments=("600546.SH",)))

    assert inc.data.loc[0, "pub_date"] == date(2026, 4, 20)
    assert inc.data.loc[0, "interest_income"] == 1.2e8
    assert bal.data.loc[0, "noncurrent_liab_1y"] == 15.5e8
    assert bal.data.loc[0, "other_receivables"] == 2.2e8
    assert bal.data.loc[0, "notes_payable"] == 4.0e8
    assert cf.data.loc[0, "cash_and_equivalents_end"] == 47.5e8
    assert cf.data.loc[0, "cash_dividend_paid"] == 12e8


def test_sina_f10_tsv_and_daily_parsing() -> None:
    inc_tsv = (
        "报表日期\t20251231\n"
        "单位\t元\n"
        "一、营业总收入\t30000000000\n"
        "三、营业利润\t5000000000\n"
        "归属于母公司所有者的净利润\t3200000000\n"
    ).encode("gbk")
    bal_tsv = (
        "报表日期\t20251231\n"
        "单位\t元\n"
        "货币资金\t7500000000\n"
        "一年内到期的非流动负债\t1550000000\n"
        "其他应收款(合计)\t220000000\n"
        "资产总计\t40000000000\n"
    ).encode("gbk")
    cf_tsv = (
        "报表日期\t20251231\n"
        "单位\t元\n"
        "经营活动产生的现金流量净额\t4800000000\n"
        "购建固定资产、无形资产和其他长期资产所支付的现金\t1000000000\n"
        "六、期末现金及现金等价物余额\t4750000000\n"
    ).encode("gbk")
    kline_json = json.dumps(
        [
            {
                "day": "2026-12-23", "open": "11.21", "high": "11.38",
                "low": "11.19", "close": "11.22", "volume": "15425600",
            }
        ]
    ).encode("utf-8")

    def fake_get(url: str, params: dict | None) -> tuple[int, bytes]:
        if "vDOWN_ProfitStatement" in url:
            return 200, inc_tsv
        if "vDOWN_BalanceSheet" in url:
            return 200, bal_tsv
        if "vDOWN_CashFlow" in url:
            return 200, cf_tsv
        return 200, kline_json

    prov = SinaF10Provider(http_get=fake_get)
    inc_df = prov.fetch(ProviderRequest(dataset="financial_income", instruments=("600546.SH",))).data
    assert inc_df.loc[0, "total_revenue"] == 30e9
    bal = prov.fetch(ProviderRequest(dataset="financial_balance", instruments=("600546.SH",))).data
    assert bal.loc[0, "noncurrent_liab_1y"] == 1.55e9
    assert bal.loc[0, "other_receivables"] == 2.2e8
    cf = prov.fetch(ProviderRequest(dataset="financial_cashflow", instruments=("600546.SH",))).data
    assert cf.loc[0, "cash_and_equivalents_end"] == 4.75e9
    daily = prov.fetch(ProviderRequest(dataset="stock_daily", instruments=("600546.SH",))).data
    assert daily.loc[0, "close"] == 11.22


def test_register_free_providers_and_legacy_bindings() -> None:
    registry = ProviderRegistry()
    registered = register_free_providers(registry)
    expected_ids = {
        EM_INCOME_BINDING.source_id,
        EM_BALANCE_BINDING.source_id,
        EM_CASHFLOW_BINDING.source_id,
        TENCENT_DAILY_BINDING.source_id,
        TENCENT_VALUATION_BINDING.source_id,
        SINA_INCOME_BINDING.source_id,
        SINA_BALANCE_BINDING.source_id,
        SINA_CASHFLOW_BINDING.source_id,
        SINA_DAILY_BINDING.source_id,
    }
    assert expected_ids.issubset({b.source_id for b in registered})
    for sid in expected_ids:
        assert sid in registry

    declared = {b.source_id for b in legacy_bindings()}
    assert expected_ids.issubset(declared)


def test_ingestion_service_end_to_end_with_eastmoney_and_tencent(tmp_path: Path) -> None:
    def fake_em_json(url: str, params: dict) -> tuple[int, dict]:
        return 200, {
            "result": {
                "data": [
                    {
                        "REPORT_DATE": "2025-12-31 00:00:00",
                        "NOTICE_DATE": "2026-04-20 00:00:00",
                        "TOTAL_OPERATE_INCOME": 300e8,
                        "OPERATE_INCOME": 300e8,
                        "OPERATE_PROFIT": 50e8,
                        "NETPROFIT": 35e8,
                        "PARENT_NETPROFIT": 32e8,
                        "FE_INTEREST_INCOME": -1.2e8,
                    }
                ]
            }
        }

    em = EastMoneyF10Provider(http_get_json=fake_em_json, default_instruments=("600546.SH",))
    reg = ProviderRegistry()
    reg.register(EM_INCOME_BINDING.source_id, em)

    svc = IngestionService(tmp_path, providers=reg)
    svc.register_contracts()
    svc.register_bindings([EM_INCOME_BINDING])

    plan = svc.plan(
        ["financial_income"],
        start=date(2025, 12, 31),
        end=date(2025, 12, 31),
        mode="full",
    )
    receipt = svc.run(plan)
    assert receipt.snapshot_id is not None
    assert receipt.published_partitions == 1

    client = open_client(tmp_path)
    res_before = client.query(
        DataQuery("financial_income", instruments=("600546.SH",), knowledge_time=date(2026, 4, 19))
    )
    assert res_before.data.empty

    res_after = client.query(
        DataQuery("financial_income", instruments=("600546.SH",), knowledge_time=date(2026, 4, 21))
    )
    assert len(res_after.data) == 1
    assert res_after.data.iloc[0]["interest_income"] == 1.2e8


def test_symbol_normalization_uses_market_prefix_ssot() -> None:
    from qdata.providers._free_utils import normalize_cn_symbol

    assert normalize_cn_symbol("920071") == ("920071", "920071.BJ", "bj920071")
    assert normalize_cn_symbol("510300") == ("510300", "510300.SH", "sh510300")
    assert normalize_cn_symbol("600546.XSHG") == ("600546", "600546.SH", "sh600546")
    assert normalize_cn_symbol("000001.XSHE") == ("000001", "000001.SZ", "sz000001")
    assert normalize_cn_symbol("830799.BJSE") == ("830799", "830799.BJ", "bj830799")


def test_sina_wan_unit_does_not_scale_eps() -> None:
    from qdata.providers.sina import parse_sina_financial_table

    tsv = (
        "报表日期\t20251231\n"
        "单位\t万元\n"
        "一、营业总收入\t300\n"
        "基本每股收益(元/股)\t1.25\n"
        "稀释每股收益(元/股)\t1.20\n"
    )
    rows = parse_sina_financial_table("financial_income", "600546.SH", tsv, "sina.f10")
    assert len(rows) == 1
    assert rows[0]["total_revenue"] == 3_000_000.0
    assert rows[0]["eps"] == 1.25
    assert rows[0]["diluted_eps"] == 1.20


def test_tencent_kline_rejects_qfqday_and_requests_unadjusted() -> None:
    seen_params: list[dict | None] = []

    def fake_get(url: str, params: dict | None) -> tuple[int, bytes]:
        seen_params.append(params)
        payload = {
            "code": 0,
            "data": {
                "sh600546": {
                    "qfqday": [["2026-12-23", "11.00", "11.10", "11.20", "10.90", "100000"]]
                }
            },
        }
        return 200, json.dumps(payload).encode("utf-8")

    prov = TencentQuoteProvider(http_get=fake_get)
    resp = prov.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("600546.SH",),
            start=date(2026, 12, 23),
            end=date(2026, 12, 23),
        )
    )
    assert resp.error is None
    assert resp.data.empty
    assert seen_params[0] is not None
    assert seen_params[0]["param"].endswith(",")


def test_tencent_valuation_drops_historical_and_missing_timestamp() -> None:
    live_bytes = _sample_tencent_qt()
    missing_ts_fields = [""] * 55
    missing_ts_fields[3] = "11.22"
    missing_ts_fields[45] = "222.43"
    no_ts_bytes = f'v_sh600546="{"~".join(missing_ts_fields)}";'.encode("gbk")

    prov_hist = TencentQuoteProvider(http_get=lambda u, p: (200, live_bytes))
    resp_hist = prov_hist.fetch(
        ProviderRequest(
            dataset="stock_valuation",
            instruments=("600546.SH",),
            start=date(2025, 1, 2),
            end=date(2025, 1, 2),
        )
    )
    assert resp_hist.data.empty

    prov_nots = TencentQuoteProvider(http_get=lambda u, p: (200, no_ts_bytes))
    resp_nots = prov_nots.fetch(
        ProviderRequest(
            dataset="stock_valuation",
            instruments=("600546.SH",),
            start=date(2026, 12, 23),
            end=date(2026, 12, 23),
        )
    )
    assert resp_nots.data.empty


def test_eastmoney_missing_notice_date_uses_statutory_deadline() -> None:
    def fake_json(url: str, params: dict) -> tuple[int, dict]:
        return 200, {
            "result": {
                "data": [
                    {
                        "REPORT_DATE": "2025-12-31 00:00:00",
                        "NOTICE_DATE": "",
                        "TOTAL_OPERATE_INCOME": 100e8,
                    }
                ]
            }
        }

    prov = EastMoneyF10Provider(http_get_json=fake_json)
    resp = prov.fetch(ProviderRequest(dataset="financial_income", instruments=("600546.SH",)))
    assert resp.error is None
    assert resp.data.loc[0, "pub_date"] == date(2026, 4, 30)


def test_p2_batch_fault_isolation_preserves_succeeded_instruments() -> None:
    # 1) EastMoneyF10Provider: 1 bad symbol + 1 good symbol
    def fake_em_json(url: str, params: dict) -> tuple[int, dict]:
        if "000001.SZ" in params.get("filter", ""):
            raise RuntimeError("timeout on 000001.SZ")
        return 200, {
            "result": {
                "data": [
                    {
                        "REPORT_DATE": "2025-12-31 00:00:00",
                        "NOTICE_DATE": "2026-04-20 00:00:00",
                        "TOTAL_OPERATE_INCOME": 300e8,
                    }
                ]
            }
        }

    em = EastMoneyF10Provider(http_get_json=fake_em_json)
    em_resp = em.fetch(
        ProviderRequest(dataset="financial_income", instruments=("000001.SZ", "600546.SH"))
    )
    assert em_resp.error is not None
    assert len(em_resp.data) == 1
    assert em_resp.data.loc[0, "symbol"] == "600546.SH"
    assert "000001.SZ" in em_resp.metadata["failed_instruments"]

    # 2) TencentQuoteProvider: 1 failing symbol + 1 good symbol
    def fake_tc_get(url: str, params: dict | None) -> tuple[int, bytes]:
        if "sz000001" in url or (params and "sz000001" in str(params.get("param", ""))):
            raise RuntimeError("tencent timeout")
        if "qt.gtimg.cn" in url:
            return 200, _sample_tencent_qt()
        return 200, _sample_tencent_kline()

    tc = TencentQuoteProvider(http_get=fake_tc_get)
    tc_val = tc.fetch(
        ProviderRequest(
            dataset="stock_valuation",
            instruments=("000001.SZ", "600546.SH"),
            end=date(2026, 12, 23),
        )
    )
    assert tc_val.error is not None
    assert len(tc_val.data) == 1
    assert "000001.SZ" in tc_val.metadata["failed_instruments"]

    tc_day = tc.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("000001.SZ", "600546.SH"),
            start=date(2026, 12, 22),
            end=date(2026, 12, 23),
        )
    )
    assert tc_day.error is not None
    assert len(tc_day.data) == 2
    assert "000001.SZ" in tc_day.metadata["failed_instruments"]

    # 3) SinaF10Provider: 1 failing symbol + 1 good symbol
    kline_json = json.dumps(
        [
            {
                "day": "2026-12-23", "open": "11.21", "high": "11.38",
                "low": "11.19", "close": "11.22", "volume": "100",
            }
        ]
    ).encode("utf-8")

    def fake_sina_get(url: str, params: dict | None) -> tuple[int, bytes]:
        if params and params.get("symbol") == "sz000001":
            raise RuntimeError("sina timeout")
        return 200, kline_json

    sina = SinaF10Provider(http_get=fake_sina_get)
    sina_day = sina.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("000001.SZ", "600546.SH"),
            start=date(2026, 12, 23),
            end=date(2026, 12, 23),
        )
    )
    assert sina_day.error is not None
    assert len(sina_day.data) == 1
    assert "000001.SZ" in sina_day.metadata["failed_instruments"]


def test_p2_dynamic_kline_limit_expands_for_long_ranges() -> None:
    tc_params: list[dict | None] = []
    sina_params: list[dict | None] = []

    tc = TencentQuoteProvider(
        http_get=lambda u, p: (tc_params.append(p) or 200, _sample_tencent_kline())
    )
    tc.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("600546.SH",),
            start=date(2020, 1, 1),
            end=date(2026, 12, 23),
        )
    )
    assert tc_params[0] is not None
    tc_limit = int(tc_params[0]["param"].split(",")[4])
    assert tc_limit > 1500

    sina = SinaF10Provider(
        http_get=lambda u, p: (sina_params.append(p) or 200, b"[]")
    )
    sina.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("600546.SH",),
            start=date(2022, 1, 1),
            end=date(2022, 12, 31),
        )
    )
    assert sina_params[0] is not None
    assert int(sina_params[0]["datalen"]) > 1000


def test_p2_eastmoney_f10_paginates_multi_page_history() -> None:
    pages_seen: list[int] = []

    def fake_paged_json(url: str, params: dict) -> tuple[int, dict]:
        pn = int(params["pageNumber"])
        pages_seen.append(pn)
        if pn == 1:
            return 200, {
                "result": {
                    "pages": 2,
                    "data": [
                        {
                            "REPORT_DATE": "2025-12-31 00:00:00",
                            "NOTICE_DATE": "2026-04-20 00:00:00",
                            "TOTAL_OPERATE_INCOME": 300e8,
                        }
                    ],
                }
            }
        return 200, {
            "result": {
                "pages": 2,
                "data": [
                    {
                        "REPORT_DATE": "2016-12-31 00:00:00",
                        "NOTICE_DATE": "2017-04-20 00:00:00",
                        "TOTAL_OPERATE_INCOME": 100e8,
                    }
                ],
            }
        }

    em = EastMoneyF10Provider(http_get_json=fake_paged_json)
    resp = em.fetch(
        ProviderRequest(
            dataset="financial_income",
            instruments=("600546.SH",),
            start=date(2016, 1, 1),
            end=date(2026, 1, 1),
        )
    )
    assert resp.error is None
    assert pages_seen == [1, 2]
    assert len(resp.data) == 2
    assert set(resp.data["report_date"]) == {date(2025, 12, 31), date(2016, 12, 31)}


def test_tencent_etf_batch_fault_isolation_and_invalid_symbol():
    def fake_get(url, params):
        param = (params or {}).get("param", "")
        if param.startswith("sh510500"):
            raise RuntimeError("timeout for 510500")
        payload = {
            "data": {
                "sh510300": {
                    "day": [["2025-01-02", "4.00", "4.05", "4.08", "3.98", "100000"]],
                }
            }
        }
        return 200, json.dumps(payload).encode("utf-8")

    prov = TencentQuoteProvider(http_get=fake_get)
    resp = prov.fetch(
        ProviderRequest(
            dataset="etf_hist",
            instruments=("BAD_SYM", "510500.SH", "510300.SH"),
            start="2025-01-01",
            end="2025-01-03",
            parameters={"adjust": "none"},
        )
    )
    assert resp.error is not None
    assert len(resp.data) == 1
    assert resp.data["etf_code"].iloc[0] == "510300.SH"
    assert set(resp.metadata["failed_instruments"]) == {"BAD_SYM", "510500.SH"}


def test_sina_invalid_symbol_isolated_in_batch():
    def fake_get(url, params):
        bars = [
            {
                "day": "2025-01-02",
                "open": "10.0",
                "high": "10.5",
                "low": "9.9",
                "close": "10.2",
                "volume": "5000",
            }
        ]
        return 200, json.dumps(bars).encode("utf-8")

    prov = SinaF10Provider(http_get=fake_get)
    resp = prov.fetch(
        ProviderRequest(
            dataset="stock_daily",
            instruments=("INVALID_CODE", "000001.SZ"),
            start="2025-01-01",
            end="2025-01-05",
        )
    )
    assert resp.error is not None
    assert len(resp.data) == 1
    assert resp.data["symbol"].iloc[0] == "000001.SZ"
    assert "INVALID_CODE" in resp.metadata["failed_instruments"]
