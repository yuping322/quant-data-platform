"""Native zero-legacy Tushare Pro provider implementing the v1/v2 Provider SPI.

Key invariants:
- ``tushare`` is lazily imported inside ``_get_pro()`` ONLY so importing this module
  (or ``qdata``) never leaks provider SDKs into the read path.
- Single-place unit normalization (aligned with ``qdata.contracts.overlay``):
  * ``stock_daily`` / ``etf_hist``: ``vol`` (手) * 100 -> shares, ``amount`` (千元) * 1000 -> CNY
  * ``stock_valuation``: ``total_mv`` / ``circ_mv`` (万元) * 10000 -> CNY,
    ``total_share`` / ``float_share`` (万股) * 10000 -> shares,
    ``turnover_rate`` (%) / 100 -> ratio
  * ``money_flow``: net inflow amounts (万元) * 10000 -> CNY, net volume (手) * 100 -> shares
  * ``block_trade``: ``vol`` (万股) * 10000 -> shares, ``amount`` (万元) * 10000 -> CNY
- Strict PIT disclosure dates: financials map ``pub_date`` from ``f_ann_date`` / ``ann_date``,
  never from ``end_date`` (period end).
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_iso_date_series, shanghai_today

from ._disclosures import resolve_revisions
from ._free_utils import resolve_instruments
from ._paging import collect_pages
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

logger = logging.getLogger(__name__)

DEFAULT_HTTP_URL = "https://api.waditu.com/dataapi"

# Supported native Tushare Pro bindings (authoritative primary source)
TUSHARE_BINDINGS: tuple[ProviderBinding, ...] = (
    ProviderBinding(
        source_id="tushare.daily",
        provider_family="tushare",
        upstream="tushare",
        endpoint="daily",
        dataset="stock_daily",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.daily_basic",
        provider_family="tushare",
        upstream="tushare",
        endpoint="daily_basic",
        dataset="stock_valuation",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.adj_factor",
        provider_family="tushare",
        upstream="tushare",
        endpoint="adj_factor",
        dataset="adj_factor",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.stk_limit",
        provider_family="tushare",
        upstream="tushare",
        endpoint="stk_limit",
        dataset="stk_limit_price",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.moneyflow",
        provider_family="tushare",
        upstream="tushare",
        endpoint="moneyflow",
        dataset="money_flow",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.fund_daily",
        provider_family="tushare",
        upstream="tushare",
        endpoint="fund_daily",
        dataset="etf_hist",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.index_daily",
        provider_family="tushare",
        upstream="tushare",
        endpoint="index_daily",
        dataset="index_daily",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.margin_detail",
        provider_family="tushare",
        upstream="tushare",
        endpoint="margin_detail",
        dataset="margin_trading",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.top_list",
        provider_family="tushare",
        upstream="tushare",
        endpoint="top_list",
        dataset="dragon_tiger",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.block_trade",
        provider_family="tushare",
        upstream="tushare",
        endpoint="block_trade",
        dataset="block_trade",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.moneyflow_hsgt",
        provider_family="tushare",
        upstream="tushare",
        endpoint="moneyflow_hsgt",
        dataset="north_money",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.trade_cal",
        provider_family="tushare",
        upstream="tushare",
        endpoint="trade_cal",
        dataset="trading_calendar",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.stock_basic",
        provider_family="tushare",
        upstream="tushare",
        endpoint="stock_basic",
        dataset="stock_info",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.income",
        provider_family="tushare",
        upstream="tushare",
        endpoint="income_vip",
        dataset="financial_income",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.balancesheet",
        provider_family="tushare",
        upstream="tushare",
        endpoint="balancesheet_vip",
        dataset="financial_balance",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.cashflow",
        provider_family="tushare",
        upstream="tushare",
        endpoint="cashflow_vip",
        dataset="financial_cashflow",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
    ProviderBinding(
        source_id="tushare.fina_indicator",
        provider_family="tushare",
        upstream="tushare",
        endpoint="fina_indicator_vip",
        dataset="fina_indicator",
        role="authoritative",
        priority=10,
        supported_markets=("CN",),
    ),
)

DEFAULT_INDEX_CODES: tuple[str, ...] = (
    "000001.SH",
    "000300.SH",
    "000905.SH",
    "000852.SH",
    "000016.SH",
    "399001.SZ",
    "399006.SZ",
    "000688.SH",
)


def _fmt_ts_date(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (date, datetime)):
        return value.strftime("%Y%m%d")
    s = str(value).strip()
    if not s or s.lower() == "none":
        return None
    digits = s[:10].replace("-", "").replace("/", "")
    return digits if len(digits) == 8 and digits.isdigit() else None


def _iso_date_series(series: pd.Series) -> pd.Series:
    return parse_iso_date_series(series)


def _num(frame: pd.DataFrame, col: str) -> pd.Series:
    return pd.to_numeric(frame[col], errors="coerce")


def _safe_str_series(series: pd.Series) -> pd.Series:
    """Convert non-null values to stripped strings while preserving missing values as None."""
    def _clean(val: Any) -> str | None:
        if val is None or pd.isna(val):
            return None
        text = str(val).strip()
        return None if not text or text.lower() in {"none", "nan", "nat"} else text

    return series.map(_clean)


def _resolve_token(explicit: str | None = None) -> str:
    for candidate in (
        explicit,
        os.environ.get("TUSHARE_TOKEN"),
        os.environ.get("QDATA_TUSHARE_TOKEN"),
        os.environ.get("ANALYSIS_TUSHARE_TOKEN"),
    ):
        if candidate and candidate.strip():
            return candidate.strip()
    return ""


def _normalize_stock_daily(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["date"] = _iso_date_series(df["trade_date"])
    for col in ("open", "high", "low", "close", "pre_close", "change"):
        if col in df.columns:
            out[col] = _num(df, col)
    if "pct_chg" in df.columns:
        out["change_pct"] = _num(df, "pct_chg")
    if "vol" in df.columns:
        out["volume"] = _num(df, "vol") * 100.0  # 手 -> 股
    if "amount" in df.columns:
        out["amount"] = _num(df, "amount") * 1000.0  # 千元 -> 元
    if "high" in out.columns and "low" in out.columns and "pre_close" in out.columns:
        pc = out["pre_close"].where(out["pre_close"] > 0)
        out["amplitude"] = (out["high"] - out["low"]) / pc * 100.0
    out["adjust"] = "none"
    return out


def _normalize_stock_valuation(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["date"] = _iso_date_series(df["trade_date"])
    out["pub_date"] = out["date"]
    col_map = {
        "pe": "pe_ratio",
        "pe_ttm": "pe_ttm",
        "pb": "pb_ratio",
        "ps": "ps_ratio",
        "dv_ratio": "dv_ratio",
        "dv_ttm": "dv_ttm",
    }
    for src, dst in col_map.items():
        if src in df.columns:
            out[dst] = _num(df, src)
    if "total_mv" in df.columns:
        out["market_cap"] = _num(df, "total_mv") * 10_000.0  # 万元 -> 元
    if "circ_mv" in df.columns:
        out["circulating_market_cap"] = _num(df, "circ_mv") * 10_000.0  # 万元 -> 元
    if "total_share" in df.columns:
        out["total_shares"] = _num(df, "total_share") * 10_000.0  # 万股 -> 股
    if "float_share" in df.columns:
        out["circulating_shares"] = _num(df, "float_share") * 10_000.0  # 万股 -> 股
    if "turnover_rate" in df.columns:
        out["turnover_ratio"] = _num(df, "turnover_rate") / 100.0  # % -> ratio
    return out


def _normalize_adj_factor(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": df["ts_code"].astype(str),
            "date": _iso_date_series(df["trade_date"]),
            "adj_factor": _num(df, "adj_factor"),
        }
    )


def _normalize_stk_limit(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": df["ts_code"].astype(str),
            "date": _iso_date_series(df["trade_date"]),
            "limit_up_price": (
                _num(df, "up_limit")
                if "up_limit" in df.columns
                else pd.Series(float("nan"), index=df.index, dtype="float64")
            ),
            "limit_down_price": (
                _num(df, "down_limit")
                if "down_limit" in df.columns
                else pd.Series(float("nan"), index=df.index, dtype="float64")
            ),
        }
    )


def net_mf_volume_shares(lots: pd.Series) -> pd.Series:
    """Convert signed moneyflow volume once. No side-bucket estimates for missing observations."""
    return pd.to_numeric(lots, errors="raise") * 100.0


def _normalize_money_flow(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["date"] = _iso_date_series(df["trade_date"])
    if "net_mf_amount" in df.columns:
        out["net_inflow"] = _num(df, "net_mf_amount") * 10_000.0
    if "net_mf_vol" in df.columns:
        out["net_mf_volume_shares"] = net_mf_volume_shares(df["net_mf_vol"])
    for prefix, dst in (
        ("elg", "super_large_net_inflow"),
        ("lg", "large_net_inflow"),
        ("md", "medium_net_inflow"),
        ("sm", "small_net_inflow"),
    ):
        buy_col, sell_col = f"buy_{prefix}_amount", f"sell_{prefix}_amount"
        if buy_col in df.columns and sell_col in df.columns:
            out[dst] = (_num(df, buy_col) - _num(df, sell_col)) * 10_000.0
    return out


def _normalize_etf_hist(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["etf_code"] = df["ts_code"].astype(str)
    out["date"] = _iso_date_series(df["trade_date"])
    for col in ("open", "high", "low", "close"):
        if col in df.columns:
            out[col] = _num(df, col)
    if "vol" in df.columns:
        out["volume"] = _num(df, "vol") * 100.0  # 手 -> 股
    if "amount" in df.columns:
        out["amount"] = _num(df, "amount") * 1000.0  # 千元 -> 元
    return out


def _normalize_index_daily(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["index_code"] = df["ts_code"].astype(str)
    out["date"] = _iso_date_series(df["trade_date"])
    for col in ("open", "high", "low", "close"):
        if col in df.columns:
            out[col] = _num(df, col)
    if "vol" in df.columns:
        out["volume"] = _num(df, "vol") * 100.0
    if "amount" in df.columns:
        out["amount"] = _num(df, "amount") * 1000.0
    return out


def _normalize_margin_trading(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["date"] = _iso_date_series(df["trade_date"])
    for src, dst in (
        ("rzye", "margin_balance"),
        ("rzmre", "margin_buy"),
        ("rzche", "margin_repay"),
        ("rqye", "short_balance"),
        ("rqmcl", "short_sell"),
    ):
        if src in df.columns:
            out[dst] = _num(df, src)
    return out


def _normalize_dragon_tiger(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["date"] = _iso_date_series(df["trade_date"])
    out["symbol"] = df["ts_code"].astype(str)
    if "reason" in df.columns:
        out["reason"] = _safe_str_series(df["reason"])
    for src, dst in (
        ("l_buy", "buy_amount"),
        ("l_sell", "sell_amount"),
        ("net_amount", "net_amount"),
    ):
        if src in df.columns:
            out[dst] = _num(df, src)
    out["rank"] = out.groupby(["date", "symbol"]).cumcount() + 1
    return out


def _normalize_block_trade(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["date"] = _iso_date_series(df["trade_date"])
    out["symbol"] = df["ts_code"].astype(str)
    if "price" in df.columns:
        out["price"] = _num(df, "price")
    if "vol" in df.columns:
        out["volume"] = _num(df, "vol") * 10_000.0  # 万股 -> 股
    if "amount" in df.columns:
        out["amount"] = _num(df, "amount") * 10_000.0  # 万元 -> 元
    if "buyer" in df.columns:
        out["buyer_broker"] = _safe_str_series(df["buyer"])
    if "seller" in df.columns:
        out["seller_broker"] = _safe_str_series(df["seller"])
    out["rank"] = out.groupby(["date", "symbol"]).cumcount() + 1
    return out


def _normalize_north_money(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["date"] = _iso_date_series(df["trade_date"])
    for src, dst in (
        ("hgt", "sh_north_net_inflow"),
        ("sgt", "sz_north_net_inflow"),
        ("north_money", "north_net_inflow"),
        ("south_money", "south_net_inflow"),
    ):
        if src in df.columns:
            # Tushare moneyflow_hsgt reports 百万元 -> 元
            out[dst] = _num(df, src) * 1_000_000.0
    if "north_net_inflow" in out.columns:
        out["net_inflow"] = out["north_net_inflow"]
    return out


def _normalize_trade_cal(df: pd.DataFrame, fetch_date: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": _iso_date_series(df["cal_date"]),
            "is_trading_day": pd.to_numeric(df["is_open"], errors="coerce").fillna(0).astype(int) == 1,
            "fetch_date": fetch_date,
        }
    )


def _normalize_stock_info(df: pd.DataFrame, fetch_date: str) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    for col in ("name", "industry"):
        if col in df.columns:
            out[col] = _safe_str_series(df[col])
    for col in ("list_date", "delist_date"):
        if col in df.columns:
            out[col] = _iso_date_series(df[col])
    out["fetch_date"] = fetch_date
    return out


def _pub_date_series(df: pd.DataFrame) -> pd.Series:
    """Resolve strict PIT disclosure date from ``f_ann_date`` falling back to ``ann_date``."""
    if "f_ann_date" in df.columns and "ann_date" in df.columns:
        f_iso = _iso_date_series(df["f_ann_date"])
        a_iso = _iso_date_series(df["ann_date"])
        return f_iso.where(f_iso.notna(), a_iso)
    if "f_ann_date" in df.columns:
        return _iso_date_series(df["f_ann_date"])
    if "ann_date" in df.columns:
        return _iso_date_series(df["ann_date"])
    return pd.Series(pd.NA, index=df.index)


def _normalize_financial_income(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["report_date"] = _iso_date_series(df["end_date"])
    out["pub_date"] = _pub_date_series(df)
    out["report_type"] = (
        _safe_str_series(df["report_type"]).fillna("1") if "report_type" in df.columns else "1"
    )
    mapping = {
        "revenue": "operating_revenue",
        "total_revenue": "total_revenue",
        "oper_cost": "operating_cost",
        "total_cogs": "total_operating_cost",
        "operate_profit": "operating_profit",
        "total_profit": "total_profit",
        "n_income": "net_profit",
        "n_income_attr_p": "net_profit_parent",
        "income_tax": "income_tax_expense",
        "sell_exp": "sale_expense",
        "admin_exp": "admin_expense",
        "fin_exp": "financial_expense",
        "rd_exp": "research_expense",
        "basic_eps": "eps",
        "diluted_eps": "diluted_eps",
        "int_exp": "interest_expense",
        "int_income": "interest_income",
        "non_oper_income": "non_operating_income",
        "non_oper_exp": "non_operating_expense",
        "invest_income": "invest_income",
        "minority_gain": "minority_interest",
        "t_compr_income": "comprehensive_income",
        "compr_inc_attr_p": "comprehensive_income_parent",
        "assets_impair_loss": "asset_impairment_loss",
        "credit_impa_loss": "credit_impairment_loss",
        "fv_value_chg_gain": "fair_value_change_income",
    }
    for src, dst in mapping.items():
        if src in df.columns:
            out[dst] = _num(df, src)
    if "total_revenue" in out:
        out["total_operating_revenue"] = out["total_revenue"]
    return out


_BALANCE_FIELDS = {
    "total_assets": "total_assets",
    "total_cur_assets": "total_current_assets",
    "total_nca": "total_non_current_assets",
    "total_liab": "total_liabilities",
    "total_cur_liab": "total_current_liabilities",
    "total_ncl": "total_non_current_liabilities",
    "total_hldr_eqy_inc_min_int": "total_equity",
    "total_hldr_eqy_exc_min_int": "equity_parent",
    "total_share": "total_shares",
    "cap_rese": "capital_reserve",
    "surplus_rese": "surplus_reserve",
    "undistr_porfit": "undistributed_profit",
    "money_cap": "cash_equivalents",
    "lt_borr": "long_term_debt",
    "st_borr": "short_term_loan",
    "non_cur_liab_due_1y": "noncurrent_liab_1y",
    "bond_payable": "bonds_payable",
    "fix_assets": "fixed_assets",
    "notes_receiv": "notes_receivable",
    "accounts_receiv": "accounts_receivable",
    "inventories": "inventory",
    "prepayment": "prepayments",
    "intan_assets": "intangible_assets",
    "acct_payable": "accounts_payable",
    "contract_assets": "contract_assets",
    "contract_liab": "contract_liabilities",
    "minority_int": "minority_interest",
    "goodwill": "goodwill",
    "oth_receiv": "other_receivables",
    "notes_payable": "notes_payable",
    "cip": "construction_in_progress",
    "adv_receipts": "advance_receipts",
    "payroll_payable": "employee_benefits_payable",
    "taxes_payable": "tax_payable",
    "div_payable": "dividend_payable",
    "int_payable": "interest_payable",
    "lt_eqt_invest": "long_term_equity_investment",
    "invest_real_estate": "investment_property",
    "defer_tax_assets": "deferred_tax_assets",
    "defer_tax_liab": "deferred_tax_liabilities",
    "oth_cur_assets": "other_current_assets",
    "oth_nca": "other_non_current_assets",
    "oth_cur_liab": "other_current_liabilities",
    "oth_ncl": "other_non_current_liabilities",
    "use_right_assets": "right_of_use_assets",
    "oth_eqt_tools": "other_equity_instruments",
}


def _normalize_financial_balance(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["report_date"] = _iso_date_series(df["end_date"])
    out["pub_date"] = _pub_date_series(df)
    out["report_type"] = (
        _safe_str_series(df["report_type"]).fillna("1") if "report_type" in df.columns else "1"
    )
    for src, dst in _BALANCE_FIELDS.items():
        if src in df.columns:
            out[dst] = _num(df, src)
    for source, target in (("total_current_assets", "current_assets"),
                           ("total_current_liabilities", "current_liabilities")):
        if source in out:
            out[target] = out[source]
    return out


def _normalize_financial_cashflow(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["report_date"] = _iso_date_series(df["end_date"])
    out["pub_date"] = _pub_date_series(df)
    out["report_type"] = (
        _safe_str_series(df["report_type"]).fillna("1") if "report_type" in df.columns else "1"
    )
    mapping = {
        "n_cashflow_act": "operating_cf",
        "n_cashflow_inv_act": "investing_cf",
        "n_cash_flows_fnc_act": "financing_cf",
        "n_incr_cash_cash_equ": "net_increase_cash",
        "c_pay_to_for_empl": "employee_cash",
        "c_paid_to_for_empl": "employee_cash",
        "c_paid_goods_s": "goods_service_cash",
        "c_disp_withdrwl_invest": "invest_disposal_cash",
        "c_recp_return_invest": "invest_income_cash",
        "c_paid_for_taxes": "tax_cash",
        "c_fr_sale_sg": "goods_sale_cash",
        "free_cashflow": "free_cash_flow",
        "c_pay_acq_const_fiolta": "capex",
        "c_cash_equ_end_period": "cash_and_equivalents_end",
        "c_prepay_amt_borr": "repay_debt_cash",
        "c_pay_dist_dpcp_int_exp": "dividend_interest_cash",
        "c_recp_borrow": "borrow_cash",
    }
    for src, dst in mapping.items():
        if src in df.columns:
            out[dst] = _num(df, src)
    return out


# inv_turn is not in Tushare's default field set. Request ratios explicitly;
# never substitute turnover days or a single-quarter figure for a yearly ratio.
FINA_FIELDS = (
    "ts_code,ann_date,end_date,eps,dt_eps,bps,roe,roe_waa,roa,grossprofit_margin,netprofit_margin,"
    "debt_to_assets,current_ratio,quick_ratio,ocf_to_or,ocf_to_profit,or_yoy,op_yoy,netprofit_yoy,"
    "dt_netprofit_yoy,profit_dedt,equity_yoy,assets_yoy,assets_turn,ar_turn,inv_turn,cash_ratio,update_flag"
)


def _normalize_fina_indicator(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["symbol"] = df["ts_code"].astype(str)
    out["report_date"] = _iso_date_series(df["end_date"])
    out["pub_date"] = _pub_date_series(df)
    for col in (
        "eps", "dt_eps", "bps", "roe", "roe_waa", "roa", "grossprofit_margin", "netprofit_margin",
        "debt_to_assets", "current_ratio", "quick_ratio", "ocf_to_or", "ocf_to_profit",
        "or_yoy", "op_yoy", "netprofit_yoy", "profit_dedt", "equity_yoy", "assets_yoy",
        "assets_turnover", "ar_turnover", "inventory_turnover", "ap_turnover", "cash_ratio",
        "netprofit_cut_yoy", "equity_to_asset", "free_cash_flow",
    ):
        if col in df.columns:
            out[col] = _num(df, col)
    for src, dst in (
        ("assets_turn", "assets_turnover"),
        ("ar_turn", "ar_turnover"),
        ("inv_turn", "inventory_turnover"),
        ("inv_turnover", "inventory_turnover"),
        ("ap_turn", "ap_turnover"),
    ):
        if src in df.columns:
            values = _num(df, src)
            out[dst] = out[dst].fillna(values) if dst in out else values
    if "dt_netprofit_yoy" in df.columns and "netprofit_cut_yoy" not in out.columns:
        out["netprofit_cut_yoy"] = _num(df, "dt_netprofit_yoy")
    return out


class TushareProvider(Provider):
    """Native Tushare Pro provider with lazy SDK import, rate limiting, and retry."""

    def __init__(
        self,
        *,
        token: str | None = None,
        http_url: str | None = None,
        pro_api: Any | None = None,
        timeout: float = 30.0,
        min_interval_sec: float = 0.0,
        max_retries: int = 3,
        retry_backoff_sec: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        index_codes: tuple[str, ...] = DEFAULT_INDEX_CODES,
    ):
        self._token = _resolve_token(token)
        self._http_url = http_url or os.environ.get("TUSHARE_HTTP_URL") or DEFAULT_HTTP_URL
        self._pro = pro_api
        self._timeout = timeout
        self._min_interval_sec = min_interval_sec
        self._max_retries = max_retries
        self._retry_backoff_sec = retry_backoff_sec
        self._sleep = sleep_fn
        self._last_call_ts = 0.0
        self._index_codes = index_codes

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return TUSHARE_BINDINGS

    def _get_pro(self) -> Any:
        if self._pro is not None:
            return self._pro
        if not self._token:
            raise RuntimeError(
                "Tushare token not configured. Set TUSHARE_TOKEN or pass token=... to TushareProvider."
            )
        import tushare as ts  # lazily imported ONLY on write-path fetch

        pro = ts.pro_api(self._token, timeout=self._timeout)
        if hasattr(pro, "_DataApi__http_url"):
            pro._DataApi__http_url = self._http_url
        self._pro = pro
        return pro

    def _call(self, endpoint: str, **kwargs: Any) -> pd.DataFrame:
        pro = self._get_pro()
        fn = getattr(pro, endpoint)
        last_exc: Exception | None = None
        for attempt in range(max(1, self._max_retries)):
            if self._min_interval_sec > 0 and self._last_call_ts > 0:
                elapsed = time.monotonic() - self._last_call_ts
                if elapsed < self._min_interval_sec:
                    self._sleep(self._min_interval_sec - elapsed)
            try:
                self._last_call_ts = time.monotonic()
                df = fn(**kwargs)
                return df if isinstance(df, pd.DataFrame) else pd.DataFrame()
            except Exception as exc:
                last_exc = exc
                if attempt + 1 < self._max_retries:
                    self._sleep(self._retry_backoff_sec * (2**attempt))
        assert last_exc is not None
        raise last_exc

    def _pages(self, endpoint: str, **kwargs: Any) -> pd.DataFrame:
        return collect_pages(lambda limit, offset: self._call(endpoint, **kwargs, limit=limit, offset=offset))

    @staticmethod
    def _check_public_balance(
        values: pd.DataFrame, matched: pd.DataFrame, audit: dict[str, Any]
    ) -> pd.DataFrame | None:
        """Require two identical sets of sparse copies AND a complete independent disclosure."""
        from .eastmoney import EastMoneyF10Provider

        row = values.iloc[0]
        fields = ["total_shares", "fixed_assets"]
        totals = ["total_assets", "total_liabilities", "total_equity"]
        if (
            len(values) != 2 or len(matched) != 2
            or set(audit["sparse_fields"]) != set(fields)
            or not set(totals) <= set(values)
            or row["report_type"] != "1"
        ):
            return None
        audit["public_check"] = "different_copies"
        if not set(values) <= set(matched):
            return None
        # Both Tushare endpoints must repeat the same rows, including null positions.
        left = values.sort_values("total_shares").reset_index(drop=True)
        right = matched[values.columns].sort_values("total_shares").reset_index(drop=True)
        if not (left.eq(right).fillna(False) | (left.isna() & right.isna())).all().all():
            return None
        audit["public_check"] = "no_matching_filing"
        filing = EastMoneyF10Provider().published_balance(
            str(row["symbol"]), date.fromisoformat(str(row["report_date"])),
            date.fromisoformat(str(row["pub_date"])),
        )
        if not filing:
            return None
        mismatches = [
            k for k in totals + fields if filing.get(k) is None
            or values[k].count() != (2 if k in totals else 1)
            or not values[k].dropna().eq(filing[k]).all()
        ]
        if mismatches:
            audit["public_check"] = "mismatch"
            audit["mismatch_fields"] = mismatches
            return None
        # Only the two independently attested cells may be restored. No inferred values.
        audit["public_check"] = "eastmoney.f10.financial_balance"
        result = left.iloc[:1].copy()
        for k in fields:
            result[k] = filing[k]
        return result

    def confirm_balances(
        self, clean: pd.DataFrame, held: pd.DataFrame, keys: list[str]
    ) -> tuple[pd.DataFrame, pd.DataFrame, list[dict[str, Any]]]:
        evidence: list[dict[str, Any]] = []
        if not held.empty and len(held) <= 6:
            for _, group in held.groupby(keys, dropna=False):
                evidence.append({})
                confirmation = self._confirm_balance(group, keys, evidence[-1])
                if confirmation is not None:
                    clean = pd.concat([clean, confirmation], ignore_index=True)
                    held = held.drop(index=group.index)
                    evidence[-1]["confirmed"] = True
        return clean, held, evidence

    def _confirm_balance(
        self, group: pd.DataFrame, keys: list[str], audit: dict[str, Any]
    ) -> pd.DataFrame | None:
        """Accept only a single actual filing covering every value in the sparse VIP copies."""
        if "_revision_flag" not in group or group[keys].isna().any().any():
            return None
        flags = pd.to_numeric(group["_revision_flag"], errors="coerce")
        values = group.drop(columns="_revision_flag")
        audit["sparse_fields"] = [
            name for name in _BALANCE_FIELDS.values()
            if name in values and values[name].isna().any() and values[name].notna().any()
        ]
        audit["conflicting_fields"] = int(values.nunique(dropna=True).gt(1).sum())
        audit["unmarked"] = int(flags.eq(0).sum())
        if not flags.eq(0).all() or values.nunique(dropna=True).gt(1).any():
            return None
        row = values.iloc[0]
        try:
            raw = self._pages(
                "balancesheet",
                ts_code=row["symbol"],
                period=_fmt_ts_date(row["report_date"]),
                report_type=row["report_type"],
                fields=",".join(("ts_code", "end_date", "ann_date", "f_ann_date",
                                 "report_type", "update_flag", *_BALANCE_FIELDS)),
            )
            audit["lookup_rows"] = len(raw)
            if raw.empty or not {"report_type", "update_flag"} <= set(raw):
                return None
            candidate = _normalize_financial_balance(raw)
            same = candidate[keys].eq(row[keys], axis="columns").fillna(False).all(axis=1)
            matched = candidate.loc[same].drop_duplicates()
            audit["matches"] = len(matched)
            audit["unmarked_matches"] = int(pd.to_numeric(raw.loc[same, "update_flag"]).eq(0).sum())
            if audit["unmarked_matches"] != int(same.sum()):
                return None
            if len(matched) != 1:
                return self._check_public_balance(values, matched, audit)
            observed = values.notna().any()
            fields = list(observed.index[observed])
            if not set(fields) <= set(matched):
                return None
            equal = values[fields].eq(matched.iloc[0][fields], axis="columns")
            if not (values[fields].isna() | equal.fillna(False)).all().all():
                return None
            return matched.reindex(columns=values.columns)
        except Exception:
            audit["lookup_failed"] = True
            # Missing access, unavailable endpoint or malformed response cannot clear a conflict.
            return None

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        ds = request.dataset
        start = _fmt_ts_date(request.start)
        end = _fmt_ts_date(request.end) or start
        part_val = str(request.parameters.get("partition_value") or "")
        trade_date = start or _fmt_ts_date(part_val)

        try:
            frame = self._dispatch(ds, trade_date=trade_date, start=start, end=end, request=request)
            return ProviderResponse(data=frame, metadata={"source": "tushare", "dataset": ds})
        except Exception as exc:
            sanitized = str(exc)
            if self._token:
                sanitized = sanitized.replace(self._token, "***")
            return ProviderResponse(error=f"{type(exc).__name__}: {sanitized}")

    def _dispatch(
        self,
        dataset: str,
        *,
        trade_date: str | None,
        start: str | None,
        end: str | None,
        request: ProviderRequest,
    ) -> pd.DataFrame:
        fetch_date = _iso_date_str(trade_date)

        instruments = resolve_instruments(request.instruments, request.parameters, ())
        days = (
            {"start_date": start, "end_date": end} if start and start != end else {"trade_date": trade_date}
        )
        daily: dict[str, tuple[str, Callable[[pd.DataFrame], pd.DataFrame]]] = {
            "stock_daily": ("daily", _normalize_stock_daily),
            "stock_valuation": ("daily_basic", _normalize_stock_valuation),
            "adj_factor": ("adj_factor", _normalize_adj_factor),
            "stk_limit_price": ("stk_limit", _normalize_stk_limit),
            "money_flow": ("moneyflow", _normalize_money_flow),
            "etf_hist": ("fund_daily", _normalize_etf_hist),
            "margin_trading": ("margin_detail", _normalize_margin_trading),
            "dragon_tiger": ("top_list", _normalize_dragon_tiger),
            "block_trade": ("block_trade", _normalize_block_trade),
            "north_money": ("moneyflow_hsgt", _normalize_north_money),
        }
        if dataset in daily:
            if not trade_date:
                return pd.DataFrame()
            api, normalize = daily[dataset]
            raw = self._pages(api, **days)
            if instruments and "ts_code" in raw:
                raw = raw.loc[raw.ts_code.isin(instruments)]
            return normalize(raw) if not raw.empty else raw
        if dataset == "index_daily":
            codes = instruments or self._index_codes
            parts: list[pd.DataFrame] = []
            for code in codes:
                raw = self._pages(
                    "index_daily",
                    ts_code=code,
                    start_date=start or trade_date,
                    end_date=end or trade_date,
                )
                if not raw.empty:
                    parts.append(_normalize_index_daily(raw))
            return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()

        # Meta / Reference
        if dataset == "trading_calendar":
            cal_start = str(request.parameters.get("cal_start") or "19900101")
            cal_end = str(request.parameters.get("cal_end") or f"{shanghai_today().year + 1}1231")
            raw = self._pages("trade_cal", exchange="SSE", start_date=cal_start, end_date=cal_end)
            return _normalize_trade_cal(raw, fetch_date) if not raw.empty else raw
        if dataset == "stock_info":
            listings = [self._pages("stock_basic", list_status=status) for status in ("L", "D", "P")]
            raw = pd.concat(listings, ignore_index=True).drop_duplicates()
            if not raw.empty and raw.ts_code.duplicated().any():
                raise ValueError("Inconsistent listing status for stock_basic")
            return _normalize_stock_info(raw, fetch_date) if not raw.empty else raw

        # Quarterly PIT Financials (queried by ann_date for strict incremental PIT)
        fin_dispatch: dict[str, tuple[str, Callable[[pd.DataFrame], pd.DataFrame]]] = {
            "financial_income": ("income_vip", _normalize_financial_income),
            "financial_balance": ("balancesheet_vip", _normalize_financial_balance),
            "financial_cashflow": ("cashflow_vip", _normalize_financial_cashflow),
            "fina_indicator": ("fina_indicator_vip", _normalize_fina_indicator),
        }
        if dataset in fin_dispatch:
            endpoint, norm_fn = fin_dispatch[dataset]
            single = trade_date and (not start or start == end)
            params: dict[str, Any] = {"ann_date": trade_date} if single else days
            # Native ingest stores report-date partitions. FullA instead collects
            # announcement days and groups them by report date after fetching.
            period = _fmt_ts_date(request.parameters.get("report_period"))
            if period:
                params = {"period": period}
            if instruments:
                params["ts_code"] = ",".join(instruments)
            if dataset == "fina_indicator":
                params["fields"] = FINA_FIELDS
            page = {key: request.parameters[key] for key in ("limit", "offset") if key in request.parameters}
            # FullA owns its page checkpoints, including the first (unbounded) call.
            if page or request.parameters.get("include_revision_flag"):
                raw = self._call(endpoint, **params, **page)
            else:
                # Match FullA's financial page size. Identical observations can
                # span a smaller offset boundary and look like a repeated page.
                raw = collect_pages(
                    lambda limit, offset: self._call(endpoint, **params, limit=limit, offset=offset),
                    limit=5000 if single and not period else 1000,
                )
            if instruments and not raw.empty and (
                "ts_code" not in raw or not raw.ts_code.isin(instruments).all()
            ):
                raise ValueError("Financial request ignored security scope")
            if period and not raw.empty and (
                "end_date" not in raw or not raw.end_date.astype(str).eq(period).all()
            ):
                raise ValueError("Financial request ignored report period")
            if not period and single and (page or instruments) and not raw.empty and (
                "ann_date" not in raw or not raw.ann_date.astype(str).eq(trade_date).all()
            ):
                raise ValueError("Financial page ignored announcement date")
            if raw.empty:
                return raw
            result = norm_fn(raw)
            if "update_flag" in raw:
                result["_revision_flag"] = raw["update_flag"]
            if request.parameters.get("include_revision_flag"):
                return result
            keys = list(DEFAULT_CONTRACTS.get(dataset).storage_key)
            clean, held, resolved = resolve_revisions(result, keys)
            evidence: list[dict[str, Any]] = []
            if dataset == "financial_balance":
                clean, held, evidence = self.confirm_balances(clean, held, keys)
            confirmed = sum(bool(item.get("confirmed")) for item in evidence)
            if not held.empty:
                # Preserve every unresolved row for raw capture and duplicate-key rejection.
                clean = pd.concat([clean, held.drop(columns="_revision_flag", errors="ignore")],
                                  ignore_index=True)
            if evidence:
                clean.attrs["balance_checks"] = evidence
            clean.attrs.update(input_rows=len(raw), resolved_revisions=resolved,
                               confirmed_filings=confirmed, unresolved_rows=len(held))
            return clean

        raise ValueError(f"Unsupported dataset for TushareProvider: {dataset}")


def _iso_date_str(ts_date: str | None) -> str:
    if ts_date and len(ts_date) == 8 and ts_date.isdigit():
        return f"{ts_date[:4]}-{ts_date[4:6]}-{ts_date[6:8]}"
    return shanghai_today().strftime("%Y-%m-%d")


__all__ = ["DEFAULT_INDEX_CODES", "TUSHARE_BINDINGS", "TushareProvider"]
