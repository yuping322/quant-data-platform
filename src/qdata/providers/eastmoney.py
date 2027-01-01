"""EastMoney F10 (datacenter-web.eastmoney.com) free PIT financial statements provider.

Zero-SDK, no-token provider serving:
- ``financial_income`` (supplement, priority=20)
- ``financial_balance`` (supplement, priority=20)
- ``financial_cashflow`` (supplement, priority=20)

Carries exact ``NOTICE_DATE -> pub_date`` for strict point-in-time queries.
"""

from __future__ import annotations

import json
import logging
import math
import time
from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

import pandas as pd
import requests  # type: ignore[import-untyped]

from ._free_utils import (
    DEFAULT_USER_AGENT,
    is_valid_secucode,
    normalize_cn_symbol,
    normalize_iso_date,
    resolve_instruments,
    statutory_pub_date,
)
from ._kline import KlineCooldown, retryable
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

logger = logging.getLogger(__name__)

DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"

EM_INCOME_BINDING = ProviderBinding(
    source_id="eastmoney.f10.financial_income",
    provider_family="eastmoney",
    upstream="eastmoney",
    endpoint="RPT_F10_FINANCE_GINCOME",
    dataset="financial_income",
    role="supplement",
    priority=20,
    supported_markets=("CN",),
)

EM_BALANCE_BINDING = ProviderBinding(
    source_id="eastmoney.f10.financial_balance",
    provider_family="eastmoney",
    upstream="eastmoney",
    endpoint="RPT_F10_FINANCE_GBALANCE",
    dataset="financial_balance",
    role="supplement",
    priority=20,
    supported_markets=("CN",),
)

EM_CASHFLOW_BINDING = ProviderBinding(
    source_id="eastmoney.f10.financial_cashflow",
    provider_family="eastmoney",
    upstream="eastmoney",
    endpoint="RPT_F10_FINANCE_GCASHFLOW",
    dataset="financial_cashflow",
    role="supplement",
    priority=20,
    supported_markets=("CN",),
)

_DATASET_TO_REPORT: dict[str, tuple[str, str]] = {
    "financial_income": ("RPT_F10_FINANCE_GINCOME", EM_INCOME_BINDING.source_id),
    "financial_balance": ("RPT_F10_FINANCE_GBALANCE", EM_BALANCE_BINDING.source_id),
    "financial_cashflow": ("RPT_F10_FINANCE_GCASHFLOW", EM_CASHFLOW_BINDING.source_id),
}


def _to_secucode(symbol: str) -> str:
    _, ts_code, _ = normalize_cn_symbol(symbol)
    return ts_code


def _sf(val: Any) -> float | None:
    if val is None or isinstance(val, bool) or val in ("", "-", "--"):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _g(row: dict[str, Any], *keys: str) -> float | None:
    for k in keys:
        v = _sf(row.get(k))
        if v is not None:
            return v
    return None


def _parse_date(val: Any) -> date | None:
    s = str(val or "").strip()[:10]
    if len(s) != 10:
        return None
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def _map_income_row(secucode: str, row: dict[str, Any], source_id: str) -> dict[str, Any] | None:
    rd = _parse_date(row.get("REPORT_DATE"))
    if rd is None:
        return None
    pub = _parse_date(row.get("NOTICE_DATE")) or statutory_pub_date(rd)
    interest_inc = _g(row, "FE_INTEREST_INCOME")
    return {
        "symbol": secucode,
        "report_date": rd,
        "pub_date": pub,
        "report_type": "1",
        "total_revenue": _g(row, "TOTAL_OPERATE_INCOME", "OPERATE_INCOME"),
        "operating_revenue": _g(row, "OPERATE_INCOME", "TOTAL_OPERATE_INCOME"),
        "total_operating_revenue": _g(row, "TOTAL_OPERATE_INCOME", "OPERATE_INCOME"),
        "operating_cost": _g(row, "OPERATE_COST"),
        "total_operating_cost": _g(row, "TOTAL_OPERATE_COST"),
        "sale_expense": _g(row, "SALE_EXPENSE"),
        "admin_expense": _g(row, "MANAGE_EXPENSE"),
        "financial_expense": _g(row, "FINANCE_EXPENSE"),
        "research_expense": _g(row, "RESEARCH_EXPENSE"),
        "interest_income": abs(interest_inc) if interest_inc is not None else None,
        "interest_expense": _g(row, "FE_INTEREST_EXPENSE"),
        "asset_impairment_loss": _g(row, "ASSET_IMPAIRMENT_INCOME", "ASSET_IMPAIRMENT_LOSS"),
        "credit_impairment_loss": _g(row, "CREDIT_IMPAIRMENT_INCOME", "CREDIT_IMPAIRMENT_LOSS"),
        "fair_value_change_income": _g(row, "FAIRVALUE_CHANGE_INCOME"),
        "invest_income": _g(row, "INVEST_INCOME"),
        "operating_profit": _g(row, "OPERATE_PROFIT"),
        "non_operating_income": _g(row, "NONBUSINESS_INCOME"),
        "non_operating_expense": _g(row, "NONBUSINESS_EXPENSE"),
        "total_profit": _g(row, "TOTAL_PROFIT"),
        "income_tax_expense": _g(row, "INCOME_TAX"),
        "net_profit": _g(row, "NETPROFIT"),
        "net_profit_parent": _g(row, "PARENT_NETPROFIT", "NETPROFIT"),
        "net_profit_cut": _g(row, "DEDUCT_PARENT_NETPROFIT"),
        "minority_interest": _g(row, "MINORITY_INTEREST"),
        "eps": _g(row, "BASIC_EPS"),
        "diluted_eps": _g(row, "DILUTED_EPS"),
        "_source": source_id,
    }


def _map_balance_row(secucode: str, row: dict[str, Any], source_id: str) -> dict[str, Any] | None:
    rd = _parse_date(row.get("REPORT_DATE"))
    if rd is None:
        return None
    pub = _parse_date(row.get("NOTICE_DATE")) or statutory_pub_date(rd)
    return {
        "symbol": secucode,
        "report_date": rd,
        "pub_date": pub,
        "report_type": "1",
        "total_assets": _g(row, "TOTAL_ASSETS"),
        "total_current_assets": _g(row, "TOTAL_CURRENT_ASSETS"),
        "current_assets": _g(row, "TOTAL_CURRENT_ASSETS"),
        "total_non_current_assets": _g(row, "TOTAL_NONCURRENT_ASSETS"),
        "total_liabilities": _g(row, "TOTAL_LIABILITIES"),
        "total_current_liabilities": _g(row, "TOTAL_CURRENT_LIAB"),
        "current_liabilities": _g(row, "TOTAL_CURRENT_LIAB"),
        "total_non_current_liabilities": _g(row, "TOTAL_NONCURRENT_LIAB"),
        "total_equity": _g(row, "TOTAL_EQUITY"),
        "equity_parent": _g(row, "TOTAL_PARENT_EQUITY", "TOTAL_EQUITY"),
        "minority_interest": _g(row, "MINORITY_EQUITY"),
        "cash_equivalents": _g(row, "MONETARYFUNDS"),
        "notes_receivable": _g(row, "NOTE_RECE"),
        "accounts_receivable": _g(row, "ACCOUNTS_RECE", "NOTE_ACCOUNTS_RECE"),
        "other_receivables": _g(row, "TOTAL_OTHER_RECE", "OTHER_RECE"),
        "prepayments": _g(row, "PREPAYMENT"),
        "inventory": _g(row, "INVENTORY"),
        "contract_assets": _g(row, "CONTRACT_ASSET"),
        "fixed_assets": _g(row, "FIXED_ASSET"),
        "construction_in_progress": _g(row, "CIP"),
        "intangible_assets": _g(row, "INTANGIBLE_ASSET"),
        "goodwill": _g(row, "GOODWILL"),
        "long_term_equity_investment": _g(row, "LONG_EQUITY_INVEST"),
        "short_term_loan": _g(row, "SHORT_LOAN"),
        "noncurrent_liab_1y": _g(row, "NONCURRENT_LIAB_1YEAR"),
        "long_term_debt": _g(row, "LONG_LOAN"),
        "bonds_payable": _g(row, "BOND_PAYABLE"),
        "operating_lease_liabilities": _g(row, "LEASE_LIAB"),
        "other_equity_instruments": _g(row, "OTHER_EQUITY_TOOL_PB", "PERPETUAL_BOND"),
        "notes_payable": _g(row, "NOTE_PAYABLE"),
        "accounts_payable": _g(row, "ACCOUNTS_PAYABLE", "NOTE_ACCOUNTS_PAYABLE"),
        "contract_liabilities": _g(row, "CONTRACT_LIAB"),
        "total_shares": _g(row, "SHARE_CAPITAL"),
        "_source": source_id,
    }


def _map_cashflow_row(secucode: str, row: dict[str, Any], source_id: str) -> dict[str, Any] | None:
    rd = _parse_date(row.get("REPORT_DATE"))
    if rd is None:
        return None
    pub = _parse_date(row.get("NOTICE_DATE")) or statutory_pub_date(rd)
    ocf = _g(row, "NETCASH_OPERATE")
    capex = _g(row, "CONSTRUCT_LONG_ASSET")
    fcf = (ocf - capex) if (ocf is not None and capex is not None) else None
    return {
        "symbol": secucode,
        "report_date": rd,
        "pub_date": pub,
        "report_type": "1",
        "operating_cf": ocf,
        "investing_cf": _g(row, "NETCASH_INVEST"),
        "financing_cf": _g(row, "NETCASH_FINANCE"),
        "net_increase_cash": _g(row, "CCE_ADD"),
        "goods_sale_cash": _g(row, "SALES_SERVICES"),
        "goods_service_cash": _g(row, "BUY_SERVICES"),
        "employee_cash": _g(row, "PAY_STAFF_CASH"),
        "tax_cash": _g(row, "PAY_ALL_TAX"),
        "capex": capex,
        "free_cash_flow": fcf,
        "depreciation_amortization": _g(row, "FA_IR_DEPR"),
        "borrow_cash": _g(row, "OBTAIN_LOAN"),
        "repay_debt_cash": _g(row, "PAY_DEBT_CASH"),
        "dividend_interest_cash": _g(row, "ASSIGN_DIVIDEND_PORFIT"),
        "cash_dividend_paid": _g(row, "ASSIGN_DIVIDEND_PORFIT"),
        "cash_and_equivalents_end": _g(row, "END_CCE", "CCE_END", "END_CASH"),
        "_source": source_id,
    }


_MAPPERS = {
    "financial_income": _map_income_row,
    "financial_balance": _map_balance_row,
    "financial_cashflow": _map_cashflow_row,
}


class EastMoneyF10Provider(Provider):
    """Free EastMoney datacenter-web F10 provider with exact PIT ``NOTICE_DATE``."""

    def __init__(
        self,
        *,
        timeout: float = 12.0,
        user_agent: str = DEFAULT_USER_AGENT,
        default_instruments: Sequence[str] = (),
        http_get_json: Callable[[str, dict[str, Any]], tuple[int, dict[str, Any]]] | None = None,
    ) -> None:
        self.timeout = timeout
        self.user_agent = user_agent
        self.default_instruments = tuple(default_instruments)
        self._http_get_json = http_get_json

    def _get_json(self, url: str, params: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if self._http_get_json is not None:
            return self._http_get_json(url, params)
        resp = requests.get(
            url,
            params=params,
            headers={"User-Agent": self.user_agent},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.status_code, resp.json()

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (EM_INCOME_BINDING, EM_BALANCE_BINDING, EM_CASHFLOW_BINDING)

    def published_balance(self, symbol: str, period: date, published: date) -> dict[str, Any] | None:
        """Independent evidence only. Never infer a date or accept a later restatement."""
        if not is_valid_secucode(symbol):
            return None
        report, source = _DATASET_TO_REPORT["financial_balance"]
        _, payload = self._get_json(DATACENTER_URL, {
            "reportName": report, "columns": "ALL",
            "filter": f"(SECUCODE=\"{symbol}\")(REPORT_DATE='{period.isoformat()}')",
            "pageNumber": 1, "pageSize": 10, "sortTypes": -1, "sortColumns": "REPORT_DATE",
        })
        result = payload.get("result") or {}
        rows = result.get("data") or []
        if len(rows) != 1 or int(result.get("count", 1)) != 1:
            return None
        row = rows[0]
        if (
            row.get("SECUCODE") != symbol or _parse_date(row.get("REPORT_DATE")) != period
            or _parse_date(row.get("NOTICE_DATE")) != published
            or _parse_date(row.get("UPDATE_DATE")) != published
        ):
            return None
        return _map_balance_row(symbol, row, source)

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        if request.dataset not in _DATASET_TO_REPORT:
            return ProviderResponse(error=f"Unsupported dataset for EastMoneyF10Provider: {request.dataset}")
        instruments = resolve_instruments(request.instruments, request.parameters, self.default_instruments)
        if not instruments:
            return ProviderResponse(
                data=pd.DataFrame(),
                error="EastMoneyF10Provider requires at least one instrument symbol",
            )
        report_name, source_id = _DATASET_TO_REPORT[request.dataset]
        mapper = _MAPPERS[request.dataset]
        page_size = int(request.parameters.get("page_size", 32))
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)

        deduped: dict[tuple[str, date, str, date], dict[str, Any]] = {}
        raw_payloads: list[dict[str, Any]] = []
        failed: dict[str, str] = {}
        last_status: int | None = None
        max_pages = max(1, int(request.parameters.get("max_pages", 20)))
        for sym in instruments:
            secucode = _to_secucode(sym)
            if not is_valid_secucode(secucode):
                failed[sym] = f"Invalid EastMoney secucode: {sym!r}"
                continue
            page_num = 1
            while page_num <= max_pages:
                params = {
                    "reportName": report_name,
                    "columns": "ALL",
                    "filter": f'(SECUCODE="{secucode}")',
                    "pageNumber": page_num,
                    "pageSize": page_size,
                    "sortTypes": -1,
                    "sortColumns": "REPORT_DATE",
                }
                try:
                    status, payload = self._get_json(DATACENTER_URL, params)
                    last_status = status
                    raw_payloads.append(payload)
                except Exception as exc:
                    failed[secucode] = str(exc)
                    break
                result_obj = payload.get("result") if isinstance(payload, dict) else None
                data_list = result_obj.get("data") if isinstance(result_obj, dict) else None
                if not isinstance(data_list, list) or not data_list:
                    break
                min_rd_on_page: str | None = None
                for raw_row in data_list:
                    if not isinstance(raw_row, dict):
                        continue
                    mapped = mapper(secucode, raw_row, source_id)
                    if mapped is None:
                        continue
                    rd_s = mapped["report_date"].isoformat()
                    if min_rd_on_page is None or rd_s < min_rd_on_page:
                        min_rd_on_page = rd_s
                    if start_s and rd_s < start_s:
                        continue
                    if end_s and rd_s > end_s:
                        continue
                    pk = (mapped["symbol"], mapped["report_date"], mapped["report_type"], mapped["pub_date"])
                    if pk in deduped and deduped[pk] != mapped:
                        failed[sym] = "Conflicting financial rows for one disclosure date"
                        continue
                    deduped[pk] = mapped
                total_pages = int(result_obj.get("pages") or 1) if isinstance(result_obj, dict) else 1
                if page_num >= total_pages:
                    break
                if start_s and min_rd_on_page is not None and min_rd_on_page < start_s:
                    break
                page_num += 1
            else:
                failed[sym] = "Financial report page budget exhausted"

        rows = list(deduped.values())
        meta: dict[str, Any] = {"endpoint": report_name, "count": len(rows)}
        if failed:
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"eastmoney F10 {report_name} failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=pd.DataFrame(rows),
            raw=json.dumps(raw_payloads, ensure_ascii=False, allow_nan=False),
            status_code=last_status or 200,
            metadata=meta,
        )


EM_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
EM_FUND_NAV_URL = "https://api.fund.eastmoney.com/f10/lsjz"

EM_ETF_HIST_BINDING = ProviderBinding(
    source_id="eastmoney.kline.etf_hist",
    provider_family="eastmoney",
    upstream="eastmoney",
    endpoint="push2his_kline",
    dataset="etf_hist",
    role="supplement",
    priority=25,
    supported_markets=("CN",),
)

EM_INDEX_DAILY_BINDING = ProviderBinding(
    source_id="eastmoney.kline.index_daily",
    provider_family="eastmoney",
    upstream="eastmoney",
    endpoint="push2his_kline",
    dataset="index_daily",
    role="supplement",
    priority=30,
    supported_markets=("CN",),
)

EM_FUND_NAV_BINDING = ProviderBinding(
    source_id="eastmoney.fund.fund_nav",
    provider_family="eastmoney",
    upstream="eastmoney",
    endpoint="f10_lsjz",
    dataset="fund_nav",
    role="authoritative",
    priority=15,
    supported_markets=("CN",),
)


def _to_eastmoney_secid(symbol: str) -> tuple[str, str]:
    """Return ``(canonical_ts_code, eastmoney_secid)`` (1.xxxxxx for SH, 0.xxxxxx for SZ/BJ)."""
    code6, ts_code, _ = normalize_cn_symbol(symbol)
    mkt = "1" if ts_code.endswith(".SH") else "0"
    return ts_code, f"{mkt}.{code6}"


def parse_eastmoney_kline_payload(
    payload: dict[str, Any],
    canonical_code: str,
    *,
    id_col: str = "etf_code",
    source_id: str = EM_ETF_HIST_BINDING.source_id,
) -> list[dict[str, Any]]:
    """Parse EastMoney ``push2his`` kline JSON into canonical OHLCV rows."""
    if isinstance(payload, dict) and payload.get("rc", 0) not in (0, "0"):
        raise ValueError("EastMoney kline response error")
    data = payload.get("data") if isinstance(payload, dict) else None
    if isinstance(data, dict):
        code, _, _ = normalize_cn_symbol(canonical_code)
        market = _to_eastmoney_secid(canonical_code)[1].split(".")[0]
        if ("code" in data and str(data["code"]) != code) or (
            "market" in data and str(data["market"]) != market
        ):
            raise ValueError("EastMoney kline returned another security")
    klines = data.get("klines") if isinstance(data, dict) else None
    if not isinstance(klines, list):
        return []
    rows: list[dict[str, Any]] = []
    for line in klines:
        parts = str(line).split(",")
        if len(parts) < 7:
            continue
        try:
            d = date.fromisoformat(parts[0][:10])
            o, c, h, lo = float(parts[1]), float(parts[2]), float(parts[3]), float(parts[4])
            vol = float(parts[5]) * 100.0  # lots -> shares
            amt = float(parts[6])
        except (ValueError, TypeError):
            continue
        rec: dict[str, Any] = {
            id_col: canonical_code,
            "date": d,
            "open": o,
            "high": h,
            "low": lo,
            "close": c,
            "volume": vol,
            "amount": amt,
            "_source": source_id,
        }
        if id_col == "etf_code":
            rec["adj_factor"] = None
        rows.append(rec)
    return rows


def parse_eastmoney_nav_payload(
    payload: dict[str, Any],
    canonical_code: str,
) -> list[dict[str, Any]]:
    """Parse EastMoney ``api.fund.eastmoney.com/f10/lsjz`` JSON into ``fund_nav`` rows."""
    data = payload.get("Data") if isinstance(payload, dict) else None
    lsjz = data.get("LSJZList") if isinstance(data, dict) else None
    if not isinstance(lsjz, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in lsjz:
        if not isinstance(item, dict):
            continue
        raw_d = str(item.get("FSRQ") or "")[:10]
        try:
            d = date.fromisoformat(raw_d)
        except ValueError:
            continue
        try:
            nav = float(item["DWJZ"]) if item.get("DWJZ") not in (None, "", "--") else None
        except (ValueError, TypeError):
            nav = None
        if nav is None:
            continue
        try:
            acc_nav = float(item["LJJZ"]) if item.get("LJJZ") not in (None, "", "--") else None
        except (ValueError, TypeError):
            acc_nav = None
        try:
            daily_ret = float(item["JZZZL"]) if item.get("JZZZL") not in (None, "", "--") else None
        except (ValueError, TypeError):
            daily_ret = None
        rows.append(
            {
                "fund_code": canonical_code,
                "date": d,
                "nav": nav,
                "acc_nav": acc_nav,
                "daily_return": daily_ret,
                "iopv": None,
                "ann_date": d,
                "_source": EM_FUND_NAV_BINDING.source_id,
            }
        )
    return rows


class EastMoneyMarketProvider(Provider):
    """Zero-SDK EastMoney provider for ETF/Index daily klines and Fund NAV."""

    def __init__(
        self,
        *,
        timeout: float = 15.0,
        cooldown: KlineCooldown | None = None,
        user_agent: str = DEFAULT_USER_AGENT,
        http_get: Callable[[str, dict[str, Any] | None], tuple[int, bytes]] | None = None,
    ) -> None:
        self.cooldown = cooldown or KlineCooldown()
        self.timeout = timeout
        self.user_agent = user_agent
        self._http_get = http_get

    def _get(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        *,
        referer: str | None = None,
        pair: object | None = None,
    ) -> tuple[int, bytes]:
        leg = "adjusted" if params and params.get("fqt") in {"1", "2"} else "raw"
        if url == EM_KLINE_URL:
            self.cooldown.check()
        if self._http_get is not None:
            try:
                status, content = self._http_get(url, params)
                if url == EM_KLINE_URL and not 200 <= status < 300:
                    response = requests.Response()
                    response.status_code = status
                    raise requests.HTTPError("EastMoney price request failed", response=response)
                return status, content
            except requests.RequestException as exc:
                if url == EM_KLINE_URL:
                    self.cooldown.rejected(exc, leg)
                raise
        if url == EM_KLINE_URL:
            self.cooldown.acquire()
        headers = {"User-Agent": self.user_agent}
        if referer:
            headers["Referer"] = referer
        for attempt in range(3):
            try:
                resp = requests.get(url, params=params, headers=headers, timeout=self.timeout)
                resp.raise_for_status()
                return resp.status_code, resp.content
            except requests.RequestException as exc:
                if url == EM_KLINE_URL and self.cooldown.rejected(exc, leg):
                    if attempt < 2 and self.cooldown.wait_once(pair):
                        # Resume only the rejected call. In particular an HFQ
                        # leg never triggers a second raw ETF download.
                        self.cooldown.acquire()
                        continue
                    raise
                if not retryable(exc) or attempt == 2:
                    raise
                time.sleep(2**attempt)
        raise RuntimeError("EastMoney retry budget exhausted")

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (EM_ETF_HIST_BINDING, EM_INDEX_DAILY_BINDING, EM_FUND_NAV_BINDING)

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        if request.dataset == "etf_hist":
            return self._fetch_kline(request, is_index=False)
        if request.dataset == "index_daily":
            return self._fetch_kline(request, is_index=True)
        if request.dataset == "fund_nav":
            return self._fetch_fund_nav(request)
        return ProviderResponse(error=f"Unsupported dataset for EastMoneyMarketProvider: {request.dataset}")

    def _fetch_kline(self, request: ProviderRequest, *, is_index: bool) -> ProviderResponse:
        start_s = str(request.start).replace("-", "")[:8] if request.start is not None else "20100101"
        end_s = str(request.end).replace("-", "")[:8] if request.end is not None else "20991231"
        adjust = str(request.parameters.get("adjust", "none" if is_index else "raw_with_adj_factor")).lower()
        fqt = {"none": "0", "raw_with_adj_factor": "0", "qfq": "1", "hfq": "2"}.get(adjust, "0")
        id_col = "index_code" if is_index else "etf_code"
        source_id = EM_INDEX_DAILY_BINDING.source_id if is_index else EM_ETF_HIST_BINDING.source_id
        rows: list[dict[str, Any]] = []
        failed: dict[str, str] = {}
        last_status: int | None = None

        instruments = resolve_instruments(request.instruments, request.parameters, ())
        if not instruments:
            return ProviderResponse(error="EastMoneyMarketProvider requires at least one instrument symbol")
        rejections = self.cooldown.rejections
        for sym in instruments:
            canonical, secid = _to_eastmoney_secid(sym)
            if not is_valid_secucode(canonical):
                failed[sym] = f"Invalid EastMoney symbol: {sym!r}"
                continue
            params = {
                "secid": secid,
                "klt": "101",
                "fqt": fqt,
                "beg": start_s,
                "end": end_s,
                "fields1": "f1,f2,f3,f4,f5,f6",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
            }
            try:
                pair = object() if not is_index and adjust == "raw_with_adj_factor" else None
                status, content = self._get(EM_KLINE_URL, params, pair=pair)
                last_status = status
                payload = json.loads(content.decode("utf-8", errors="ignore"))
                parsed = parse_eastmoney_kline_payload(payload, canonical, id_col=id_col, source_id=source_id)
                if not is_index and parsed:
                    hfq_map: dict[date, float] = {}
                    if adjust == "raw_with_adj_factor":
                        hfq_params = {**params, "fqt": "2"}
                        _, hfq_content = self._get(EM_KLINE_URL, hfq_params, pair=pair)
                        hfq_payload = json.loads(hfq_content.decode("utf-8", errors="ignore"))
                        adjusted = parse_eastmoney_kline_payload(
                            hfq_payload, canonical, id_col=id_col, source_id=source_id
                        )
                        hfq_map = {r["date"]: r["close"] for r in adjusted}
                        if len(hfq_map) != len(adjusted) or any(
                            not math.isfinite(value) or value <= 0 for value in hfq_map.values()
                        ):
                            raise ValueError("Invalid or duplicate adjusted ETF close")
                    for r in parsed:
                        hc = hfq_map.get(r["date"])
                        if (
                            adjust == "raw_with_adj_factor"
                            and hc is not None
                            and r["close"]
                            and r["close"] > 0
                        ):
                            r["adj_factor"] = round(hc / r["close"], 8)
                        else:
                            r["adj_factor"] = None
                rows.extend(parsed)
            except Exception as exc:
                logger.warning("EastMoney kline failed for %s: %s", sym, exc)
                failed[sym] = str(exc)

        meta: dict[str, Any] = {"endpoint": "push2his_kline", "count": len(rows)}
        if failed:
            if self.cooldown.rejections > rejections and self.cooldown.reason == "rate_limited":
                meta["rate_limited"] = True
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"eastmoney kline failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=pd.DataFrame(rows),
            status_code=last_status or 200,
            metadata=meta,
        )

    def _fetch_fund_nav(self, request: ProviderRequest) -> ProviderResponse:
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)
        page_size = int(request.parameters.get("page_size", 40))
        max_pages = int(request.parameters.get("max_pages", 100))
        rows: list[dict[str, Any]] = []
        last_status: int | None = None

        instruments = resolve_instruments(request.instruments, request.parameters, ())
        if not instruments:
            return ProviderResponse(error="EastMoneyMarketProvider requires at least one instrument symbol")
        for sym in instruments:
            code6, canonical, _ = normalize_cn_symbol(sym)
            if not is_valid_secucode(canonical):
                return ProviderResponse(error=f"Invalid EastMoney fund symbol: {sym!r}")
            referer = f"https://fundf10.eastmoney.com/jjjz_{code6}.html"
            for page in range(1, max_pages + 1):
                params = {
                    "fundCode": code6,
                    "pageIndex": str(page),
                    "pageSize": str(page_size),
                    "startDate": start_s,
                    "endDate": end_s,
                }
                try:
                    status, content = self._get(EM_FUND_NAV_URL, params, referer=referer)
                    last_status = status
                    payload = json.loads(content.decode("utf-8", errors="ignore"))
                    parsed = parse_eastmoney_nav_payload(payload, canonical)
                    if not parsed:
                        break
                    rows.extend(parsed)
                    if len(parsed) < page_size:
                        break
                except Exception as exc:
                    return ProviderResponse(error=f"eastmoney fund_nav failed for {sym}: {exc}")

        df = pd.DataFrame(rows)
        if not df.empty:
            df = (
                df.drop_duplicates(subset=["fund_code", "date"], keep="last")
                .sort_values(["date", "fund_code"])
                .reset_index(drop=True)
            )
        return ProviderResponse(
            data=df,
            status_code=last_status or 200,
            metadata={"endpoint": "f10_lsjz", "count": len(df)},
        )


__all__ = [
    "EM_BALANCE_BINDING",
    "EM_CASHFLOW_BINDING",
    "EM_ETF_HIST_BINDING",
    "EM_FUND_NAV_BINDING",
    "EM_INCOME_BINDING",
    "EM_INDEX_DAILY_BINDING",
    "EastMoneyF10Provider",
    "EastMoneyMarketProvider",
    "parse_eastmoney_kline_payload",
    "parse_eastmoney_nav_payload",
]
