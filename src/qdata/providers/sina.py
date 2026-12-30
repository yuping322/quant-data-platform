"""Sina Finance free F10 financial statements & daily kline fallback provider.

Zero-SDK, no-token provider serving:
- ``financial_income`` (supplement, priority=30): ``vDOWN_ProfitStatement``
- ``financial_balance`` (supplement, priority=30): ``vDOWN_BalanceSheet``
- ``financial_cashflow`` (supplement, priority=30): ``vDOWN_CashFlow``
- ``stock_daily`` (emergency, priority=40): ``CN_MarketData.getKLineData``

Note: Sina F10 TSV tables are denominated in CNY (元) and do not include a
separate disclosure date; ``pub_date`` conservatively falls back to statutory
filing deadlines or ``report_date`` when merged behind higher-priority sources
that carry exact ``pub_date``.
"""
from __future__ import annotations

import json
import math
from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

import pandas as pd
import requests  # type: ignore[import-untyped]

from ._free_utils import (
    DEFAULT_USER_AGENT,
    estimate_kline_limit,
    is_valid_secucode,
    normalize_cn_symbol,
    normalize_iso_date,
    resolve_instruments,
    statutory_pub_date,
)
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

SINA_REFERER = "https://finance.sina.com.cn/"

SINA_F10_URL = (
    "https://money.finance.sina.com.cn/corp/go.php/{endpoint}/displaytype/4/stockid/{code}/ctrl/all.phtml"
)
SINA_KLINE_URL = (
    "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
)

SINA_INCOME_BINDING = ProviderBinding(
    source_id="sina.f10.financial_income",
    provider_family="sina",
    upstream="sina",
    endpoint="vDOWN_ProfitStatement",
    dataset="financial_income",
    role="supplement",
    priority=30,
    supported_markets=("CN",),
)

SINA_BALANCE_BINDING = ProviderBinding(
    source_id="sina.f10.financial_balance",
    provider_family="sina",
    upstream="sina",
    endpoint="vDOWN_BalanceSheet",
    dataset="financial_balance",
    role="supplement",
    priority=30,
    supported_markets=("CN",),
)

SINA_CASHFLOW_BINDING = ProviderBinding(
    source_id="sina.f10.financial_cashflow",
    provider_family="sina",
    upstream="sina",
    endpoint="vDOWN_CashFlow",
    dataset="financial_cashflow",
    role="supplement",
    priority=30,
    supported_markets=("CN",),
)

SINA_DAILY_BINDING = ProviderBinding(
    source_id="sina.quote.stock_daily",
    provider_family="sina",
    upstream="sina",
    endpoint="CN_MarketData.getKLineData",
    dataset="stock_daily",
    role="emergency",
    priority=40,
    supported_markets=("CN",),
)

_SINA_F10_ENDPOINTS: dict[str, tuple[str, str]] = {
    "financial_income": ("vDOWN_ProfitStatement", SINA_INCOME_BINDING.source_id),
    "financial_balance": ("vDOWN_BalanceSheet", SINA_BALANCE_BINDING.source_id),
    "financial_cashflow": ("vDOWN_CashFlow", SINA_CASHFLOW_BINDING.source_id),
}

_NON_MONETARY_LABEL_MARKERS = ("每股", "元/股", "比例", "率")


def _normalize_symbol(symbol: str) -> tuple[str, str, str]:
    """Return ``(code6, ts_code, sina_code)`` using canonical ``market_prefix`` SSoT."""
    return normalize_cn_symbol(symbol)


def _sf(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    s = str(val).strip().replace(",", "")
    if s in ("", "-", "--", "nan", "None"):
        return None
    try:
        num = float(s)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _conservative_pub_date(rd: date) -> date:
    """Statutory A-share filing deadline fallback when Sina F10 lacks exact notice date."""
    return statutory_pub_date(rd)


def _detect_unit_scale(unit_text: str) -> float:
    if "亿元" in unit_text:
        return 100_000_000.0
    if "万元" in unit_text:
        return 10_000.0
    if "千元" in unit_text:
        return 1_000.0
    return 1.0


def _is_non_monetary_row(label: str) -> bool:
    return any(marker in label for marker in _NON_MONETARY_LABEL_MARKERS)


def parse_sina_f10_tsv(tsv_text: str) -> tuple[list[date], dict[str, list[float | None]]]:
    """Parse Sina F10 GBK-decoded TSV into ``(report_dates, {row_label: [values...]})``."""
    lines = [line.split("\t") for line in tsv_text.splitlines() if line.strip()]
    if not lines:
        return [], {}
    header = lines[0]
    dates: list[date] = []
    valid_cols: list[int] = []
    for idx in range(1, len(header)):
        raw_d = header[idx].strip().replace("-", "")
        if len(raw_d) == 8 and raw_d.isdigit():
            try:
                dates.append(date(int(raw_d[:4]), int(raw_d[4:6]), int(raw_d[6:8])))
                valid_cols.append(idx)
            except ValueError:
                continue

    unit_scale = 1.0
    if len(lines) > 1 and lines[1][0].strip() == "单位":
        unit_text = lines[1][1].strip() if len(lines[1]) > 1 else ""
        unit_scale = _detect_unit_scale(unit_text)

    table: dict[str, list[float | None]] = {}
    for row in lines[1:]:
        label = row[0].strip()
        if not label or label == "单位":
            continue
        row_scale = 1.0 if _is_non_monetary_row(label) else unit_scale
        vals: list[float | None] = []
        for col_idx in valid_cols:
            v = _sf(row[col_idx]) if col_idx < len(row) else None
            vals.append(v * row_scale if v is not None else None)
        # Keep first non-trivial occurrence if a label repeats in supplemental notes
        if label not in table:
            table[label] = vals
    return dates, table


def _pick(table: dict[str, list[float | None]], idx: int, *labels: str) -> float | None:
    for lbl in labels:
        vals = table.get(lbl)
        if vals is not None and idx < len(vals) and vals[idx] is not None:
            return vals[idx]
    return None


def parse_sina_financial_table(
    dataset: str,
    ts_code: str,
    tsv_text: str,
    source_id: str,
) -> list[dict[str, Any]]:
    """Map Sina F10 TSV text to canonical qdata rows for income/balance/cashflow."""
    dates, table = parse_sina_f10_tsv(tsv_text)
    rows: list[dict[str, Any]] = []
    for i, rd in enumerate(dates):
        pub = _conservative_pub_date(rd)
        if dataset == "financial_income":
            rows.append(
                {
                    "symbol": ts_code,
                    "report_date": rd,
                    "pub_date": pub,
                    "report_type": "1",
                    "total_revenue": _pick(table, i, "一、营业总收入", "营业收入"),
                    "operating_revenue": _pick(table, i, "营业收入", "一、营业总收入"),
                    "total_operating_revenue": _pick(table, i, "一、营业总收入", "营业收入"),
                    "operating_cost": _pick(table, i, "营业成本"),
                    "total_operating_cost": _pick(table, i, "二、营业总成本"),
                    "sale_expense": _pick(table, i, "销售费用"),
                    "admin_expense": _pick(table, i, "管理费用"),
                    "financial_expense": _pick(table, i, "财务费用"),
                    "research_expense": _pick(table, i, "研发费用"),
                    "asset_impairment_loss": _pick(table, i, "资产减值损失"),
                    "credit_impairment_loss": _pick(table, i, "信用减值损失"),
                    "fair_value_change_income": _pick(table, i, "公允价值变动收益"),
                    "invest_income": _pick(table, i, "投资收益"),
                    "operating_profit": _pick(table, i, "三、营业利润"),
                    "non_operating_income": _pick(table, i, "加:营业外收入", "营业外收入"),
                    "non_operating_expense": _pick(table, i, "减:营业外支出", "营业外支出"),
                    "total_profit": _pick(table, i, "四、利润总额"),
                    "income_tax_expense": _pick(table, i, "减:所得税费用", "所得税费用"),
                    "net_profit": _pick(table, i, "五、净利润", "净利润"),
                    "net_profit_parent": _pick(table, i, "归属于母公司所有者的净利润"),
                    "minority_interest": _pick(table, i, "少数股东损益"),
                    "eps": _pick(table, i, "基本每股收益(元/股)", "基本每股收益"),
                    "diluted_eps": _pick(table, i, "稀释每股收益(元/股)", "稀释每股收益"),
                    "_source": source_id,
                }
            )
        elif dataset == "financial_balance":
            rows.append(
                {
                    "symbol": ts_code,
                    "report_date": rd,
                    "pub_date": pub,
                    "report_type": "1",
                    "total_assets": _pick(table, i, "资产总计"),
                    "total_current_assets": _pick(table, i, "流动资产合计"),
                    "current_assets": _pick(table, i, "流动资产合计"),
                    "total_non_current_assets": _pick(table, i, "非流动资产合计"),
                    "total_liabilities": _pick(table, i, "负债合计"),
                    "total_current_liabilities": _pick(table, i, "流动负债合计"),
                    "current_liabilities": _pick(table, i, "流动负债合计"),
                    "total_non_current_liabilities": _pick(table, i, "非流动负债合计"),
                    "total_equity": _pick(table, i, "所有者权益(或股东权益)合计", "股东权益合计"),
                    "equity_parent": _pick(
                        table, i, "归属于母公司股东权益合计", "归属于母公司所有者权益合计"
                    ),
                    "minority_interest": _pick(table, i, "少数股东权益"),
                    "cash_equivalents": _pick(table, i, "货币资金"),
                    "notes_receivable": _pick(table, i, "应收票据"),
                    "accounts_receivable": _pick(table, i, "应收账款", "应收票据及应收账款"),
                    "other_receivables": _pick(table, i, "其他应收款(合计)", "其他应收款"),
                    "prepayments": _pick(table, i, "预付款项"),
                    "inventory": _pick(table, i, "存货"),
                    "contract_assets": _pick(table, i, "合同资产"),
                    "fixed_assets": _pick(table, i, "固定资产(合计)", "固定资产"),
                    "construction_in_progress": _pick(table, i, "在建工程(合计)", "在建工程"),
                    "intangible_assets": _pick(table, i, "无形资产"),
                    "goodwill": _pick(table, i, "商誉"),
                    "long_term_equity_investment": _pick(table, i, "长期股权投资"),
                    "short_term_loan": _pick(table, i, "短期借款"),
                    "noncurrent_liab_1y": _pick(table, i, "一年内到期的非流动负债"),
                    "long_term_debt": _pick(table, i, "长期借款"),
                    "bonds_payable": _pick(table, i, "应付债券"),
                    "operating_lease_liabilities": _pick(table, i, "租赁负债"),
                    "notes_payable": _pick(table, i, "应付票据"),
                    "accounts_payable": _pick(table, i, "应付账款", "应付票据及应付账款"),
                    "contract_liabilities": _pick(table, i, "合同负债"),
                    "total_shares": _pick(table, i, "实收资本(或股本)"),
                    "_source": source_id,
                }
            )
        elif dataset == "financial_cashflow":
            ocf = _pick(table, i, "经营活动产生的现金流量净额")
            capex = _pick(table, i, "购建固定资产、无形资产和其他长期资产所支付的现金")
            fcf = (ocf - capex) if (ocf is not None and capex is not None) else None
            rows.append(
                {
                    "symbol": ts_code,
                    "report_date": rd,
                    "pub_date": pub,
                    "report_type": "1",
                    "operating_cf": ocf,
                    "investing_cf": _pick(table, i, "投资活动产生的现金流量净额"),
                    "financing_cf": _pick(table, i, "筹资活动产生的现金流量净额"),
                    "net_increase_cash": _pick(
                        table, i, "五、现金及现金等价物净增加额", "现金及现金等价物净增加额"
                    ),
                    "goods_sale_cash": _pick(table, i, "销售商品、提供劳务收到的现金"),
                    "goods_service_cash": _pick(table, i, "购买商品、接受劳务支付的现金"),
                    "employee_cash": _pick(table, i, "支付给职工以及为职工支付的现金"),
                    "tax_cash": _pick(table, i, "支付的各项税费"),
                    "capex": capex,
                    "free_cash_flow": fcf,
                    "depreciation_amortization": _pick(
                        table, i, "固定资产折旧、油气资产折耗、生产性物资折旧", "固定资产折旧"
                    ),
                    "borrow_cash": _pick(table, i, "取得借款收到的现金"),
                    "repay_debt_cash": _pick(table, i, "偿还债务支付的现金"),
                    "dividend_interest_cash": _pick(table, i, "分配股利、利润或偿付利息所支付的现金"),
                    "cash_dividend_paid": _pick(table, i, "分配股利、利润或偿付利息所支付的现金"),
                    "cash_and_equivalents_end": _pick(
                        table, i, "六、期末现金及现金等价物余额", "期末现金及现金等价物余额"
                    ),
                    "_source": source_id,
                }
            )
    return rows


class SinaF10Provider(Provider):
    """Free Sina Finance provider for F10 three statements and emergency daily klines."""

    def __init__(
        self,
        *,
        timeout: float = 12.0,
        user_agent: str = DEFAULT_USER_AGENT,
        default_instruments: Sequence[str] = (),
        http_get: Callable[[str, dict[str, Any] | None], tuple[int, bytes]] | None = None,
    ) -> None:
        self.timeout = timeout
        self.user_agent = user_agent
        self.default_instruments = tuple(default_instruments)
        self._http_get = http_get

    def _get(self, url: str, params: dict[str, Any] | None = None) -> tuple[int, bytes]:
        if self._http_get is not None:
            return self._http_get(url, params)
        resp = requests.get(
            url,
            params=params,
            headers={"User-Agent": self.user_agent, "Referer": SINA_REFERER},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.status_code, resp.content

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (
            SINA_INCOME_BINDING,
            SINA_BALANCE_BINDING,
            SINA_CASHFLOW_BINDING,
            SINA_DAILY_BINDING,
        )

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        instruments = resolve_instruments(
            request.instruments, request.parameters, self.default_instruments
        )
        if not instruments:
            return ProviderResponse(
                data=pd.DataFrame(),
                error="SinaF10Provider requires at least one instrument symbol",
            )
        if request.dataset in _SINA_F10_ENDPOINTS:
            return self._fetch_f10(request, instruments)
        if request.dataset == "stock_daily":
            return self._fetch_daily(request, instruments)
        return ProviderResponse(error=f"Unsupported dataset for SinaF10Provider: {request.dataset}")

    def _fetch_f10(self, request: ProviderRequest, instruments: tuple[str, ...]) -> ProviderResponse:
        endpoint, source_id = _SINA_F10_ENDPOINTS[request.dataset]
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)
        rows: list[dict[str, Any]] = []
        raw_texts: list[str] = []
        failed: dict[str, str] = {}
        last_status: int | None = None

        for sym in instruments:
            code6, ts_code, _ = _normalize_symbol(sym)
            if not is_valid_secucode(ts_code):
                failed[sym] = f"Invalid Sina symbol: {sym!r}"
                continue
            url = SINA_F10_URL.format(endpoint=endpoint, code=code6)
            try:
                status, content = self._get(url, None)
                last_status = status
                text = content.decode("gbk", errors="ignore")
                raw_texts.append(text)
            except Exception as exc:
                failed[ts_code] = str(exc)
                continue
            for row in parse_sina_financial_table(request.dataset, ts_code, text, source_id):
                rd_s = row["report_date"].isoformat()
                if start_s and rd_s < start_s:
                    continue
                if end_s and rd_s > end_s:
                    continue
                rows.append(row)

        meta: dict[str, Any] = {"endpoint": endpoint, "count": len(rows)}
        if failed:
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"sina F10 {endpoint} failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=pd.DataFrame(rows),
            raw="\n---\n".join(raw_texts),
            status_code=last_status or 200,
            metadata=meta,
        )

    def _fetch_daily(self, request: ProviderRequest, instruments: tuple[str, ...]) -> ProviderResponse:
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)
        datalen = estimate_kline_limit(
            request.start,
            request.end,
            request.parameters.get("limit"),
            from_today=True,
        )
        rows: list[dict[str, Any]] = []
        raw_chunks: list[bytes] = []
        failed: dict[str, str] = {}
        last_status: int | None = None

        for sym in instruments:
            _, ts_code, sina_code = _normalize_symbol(sym)
            if not is_valid_secucode(ts_code):
                failed[sym] = f"Invalid Sina symbol: {sym!r}"
                continue
            params = {"symbol": sina_code, "scale": "240", "ma": "no", "datalen": str(datalen)}
            try:
                status, content = self._get(SINA_KLINE_URL, params)
                last_status = status
                raw_chunks.append(content)
                bars = json.loads(content.decode("utf-8", errors="ignore"))
            except Exception as exc:
                failed[ts_code] = str(exc)
                continue
            if not isinstance(bars, list):
                continue
            for bar in bars:
                if not isinstance(bar, dict):
                    continue
                day_str = str(bar.get("day") or "")[:10]
                try:
                    d = date.fromisoformat(day_str)
                except ValueError:
                    continue
                o, h = _sf(bar.get("open")), _sf(bar.get("high"))
                lo, c = _sf(bar.get("low")), _sf(bar.get("close"))
                if None in (o, h, lo, c):
                    continue
                assert o is not None and h is not None and lo is not None and c is not None
                if (not start_s or day_str >= start_s) and (not end_s or day_str <= end_s):
                    # Leave pre_close None on unadjusted bars to avoid split/ex-div distortion.
                    rows.append(
                        {
                            "symbol": ts_code,
                            "date": d,
                            "open": o,
                            "high": h,
                            "low": lo,
                            "close": c,
                            "pre_close": None,
                            "change": None,
                            "change_pct": None,
                            "amplitude": None,
                            "volume": _sf(bar.get("volume")),
                            "adjust": "none",
                            "_source": SINA_DAILY_BINDING.source_id,
                        }
                    )

        meta: dict[str, Any] = {"endpoint": SINA_DAILY_BINDING.endpoint, "count": len(rows)}
        if failed:
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"sina kline failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        df = pd.DataFrame(rows)
        if not df.empty:
            for col in (
                "open", "high", "low", "close", "pre_close",
                "change", "change_pct", "amplitude", "volume",
            ):
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=df,
            raw=b"\n".join(raw_chunks),
            status_code=last_status or 200,
            metadata=meta,
        )


__all__ = [
    "SINA_BALANCE_BINDING",
    "SINA_CASHFLOW_BINDING",
    "SINA_DAILY_BINDING",
    "SINA_INCOME_BINDING",
    "SinaF10Provider",
    "parse_sina_f10_tsv",
    "parse_sina_financial_table",
]
