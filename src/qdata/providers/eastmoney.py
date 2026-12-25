"""EastMoney F10 (datacenter-web.eastmoney.com) free PIT financial statements provider.

Zero-SDK, no-token provider serving:
- ``financial_income`` (supplement, priority=20)
- ``financial_balance`` (supplement, priority=20)
- ``financial_cashflow`` (supplement, priority=20)

Carries exact ``NOTICE_DATE -> pub_date`` for strict point-in-time queries.
"""
from __future__ import annotations

import json
import math
from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

import pandas as pd
import requests

from ._free_utils import (
    DEFAULT_USER_AGENT,
    is_valid_secucode,
    normalize_cn_symbol,
    resolve_instruments,
    statutory_pub_date,
)
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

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

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        if request.dataset not in _DATASET_TO_REPORT:
            return ProviderResponse(
                error=f"Unsupported dataset for EastMoneyF10Provider: {request.dataset}"
            )
        instruments = resolve_instruments(
            request.instruments, request.parameters, self.default_instruments
        )
        if not instruments:
            return ProviderResponse(
                data=pd.DataFrame(),
                error="EastMoneyF10Provider requires at least one instrument symbol",
            )
        report_name, source_id = _DATASET_TO_REPORT[request.dataset]
        mapper = _MAPPERS[request.dataset]
        page_size = int(request.parameters.get("page_size", 32))
        start_s = str(request.start)[:10] if request.start is not None else ""
        end_s = str(request.end)[:10] if request.end is not None else ""

        deduped: dict[tuple[str, date, str], dict[str, Any]] = {}
        raw_payloads: list[dict[str, Any]] = []
        last_status: int | None = None
        for sym in instruments:
            secucode = _to_secucode(sym)
            if not is_valid_secucode(secucode):
                return ProviderResponse(error=f"Invalid EastMoney secucode: {sym!r}")
            params = {
                "reportName": report_name,
                "columns": "ALL",
                "filter": f'(SECUCODE="{secucode}")',
                "pageNumber": 1,
                "pageSize": page_size,
                "sortTypes": -1,
                "sortColumns": "REPORT_DATE",
            }
            try:
                status, payload = self._get_json(DATACENTER_URL, params)
                last_status = status
                raw_payloads.append(payload)
            except Exception as exc:
                return ProviderResponse(
                    error=f"eastmoney F10 {report_name} failed for {secucode}: {exc}"
                )
            data_list = (payload.get("result") or {}).get("data") if isinstance(payload, dict) else None
            if not isinstance(data_list, list):
                continue
            for raw_row in data_list:
                if not isinstance(raw_row, dict):
                    continue
                mapped = mapper(secucode, raw_row, source_id)
                if mapped is None:
                    continue
                rd_s = mapped["report_date"].isoformat()
                if start_s and rd_s < start_s:
                    continue
                if end_s and rd_s > end_s:
                    continue
                pk = (mapped["symbol"], mapped["report_date"], mapped["report_type"])
                existing = deduped.get(pk)
                if existing is None or mapped["pub_date"] >= existing["pub_date"]:
                    deduped[pk] = mapped

        rows = list(deduped.values())
        return ProviderResponse(
            data=pd.DataFrame(rows),
            raw=json.dumps(raw_payloads, ensure_ascii=False),
            status_code=last_status or 200,
            metadata={"endpoint": report_name, "count": len(rows)},
        )


__all__ = [
    "EM_BALANCE_BINDING",
    "EM_CASHFLOW_BINDING",
    "EM_INCOME_BINDING",
    "EastMoneyF10Provider",
]
