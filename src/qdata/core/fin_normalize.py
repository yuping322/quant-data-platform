"""财务数据归一化 — 字段名映射、类型转换、缓存

将财务数据（利润表/资产负债表/现金流量表）的中文/英文字段名
统一映射到标准英文名，供 factors.financials 和 data.session_cache 共用。

原定义在 factors/financials.py，下沉到 core 层以消除 data→factors 反向依赖。
"""

from __future__ import annotations

import pandas as pd

from .fin_cache import (
    _df_key,
    _norm_balance_cache,
    _norm_cashflow_cache,
    _norm_income_cache,
)

_NS = "fin"

_FIN_INCOME_EN_COLS = {
    "total_revenue",
    "operating_revenue",
    "operating_profit",
    "net_profit",
    "total_profit",
    "operating_cost",
    "total_operating_cost",
    "sale_expense",
    "admin_expense",
    "financial_expense",
    "research_expense",
    "interest_expense",
    "asset_impairment_loss",
    "income_tax_expense",
    "eps",
    "adjusted_net_profit",
    "net_profit_parent",
    "minority_interest",
    "interest_income",
    "non_operating_income",
    "non_operating_expense",
    "diluted_eps",
    "fair_value_change_income",
    "invest_income",
    "operate_net_income",
    "total_shares",
    "net_interest_expense",
}

_FIN_BALANCE_EN_COLS = {
    "total_assets",
    "total_liabilities",
    "total_equity",
    "current_assets",
    "current_liabilities",
    "inventory",
    "accounts_receivable",
    "accounts_payable",
    "long_term_debt",
    "fixed_assets",
    "cash_equivalents",
    "notes_payable",
    "notes_receivable",
    "advance_receipts",
    "contract_liability",
    "non_current_liabilities",
    "non_current_assets",
    "prepayments",
    "bonds_payable",
    "equity_parent",
    "capital_reserve",
    "surplus_reserve",
    "undistributed_profit",
    "total_shares",
    "short_term_loan",
    "construction_in_progress",
    "intangible_assets",
    "other_equity_instruments",
    "total_current_assets",
    "total_non_current_assets",
    "total_current_liabilities",
    "total_non_current_liabilities",
}

_FIN_CASHFLOW_MAP = {
    "operating_cf": "operating_cash_flow",
    "investing_cf": "invest_cash_flow",
    "financing_cf": "financing_cash_flow",
    "net_increase_cash": "net_increase_cash",
    "goods_service_cash": "goods_sale_cash",
    "employee_cash": "employee_cash",
    "tax_cash": "tax_cash",
}
_FIN_CASHFLOW_EN_COLS = set(_FIN_CASHFLOW_MAP.keys())


def _normalize_income(df: pd.DataFrame) -> pd.DataFrame:
    """标准化利润表字段。"""
    if df is None or df.empty:
        return pd.DataFrame()
    key = (_NS, _df_key(df), len(df))
    cached = _norm_income_cache.get(key)
    if cached is not None:
        return cached
    df = df.copy()
    field_map = {
        "净利润": "net_profit",
        "归属于母公司股东的净利润": "net_profit_parent",
        "归母净利润": "net_profit_parent",
        "营业总收入": "total_revenue",
        "营业收入": "operating_revenue",
        "利润总额": "total_profit",
        "营业利润": "operating_profit",
        "营业成本": "operating_cost",
        "营业总成本": "total_operating_cost",
        "销售费用": "sale_expense",
        "管理费用": "admin_expense",
        "财务费用": "financial_expense",
        "研发费用": "research_expense",
        "资产减值损失": "asset_impairment_loss",
        "所得税费用": "income_tax_expense",
        "利息支出": "interest_expense",
        "每股收益": "eps",
        "扣除非经常性损益后的净利润": "adjusted_net_profit",
        "营业外收入": "non_operating_income",
        "营业外支出": "non_operating_expense",
        "利息净支出": "net_interest_expense",
        "少数股东损益": "minority_interest",
    }
    for old, new in field_map.items():
        if old in df.columns:
            mapped = pd.to_numeric(df[old], errors="coerce")
            if new in df.columns:
                df[new] = df[new].fillna(mapped)
            else:
                df[new] = mapped
    for col in _FIN_INCOME_EN_COLS:
        if col in df.columns and col not in df.columns.intersection(
            set(field_map.values())
        ):
            df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in [
        "interest_expense",
        "income_tax_expense",
        "sale_expense",
        "admin_expense",
        "financial_expense",
        "non_operating_income",
        "non_operating_expense",
        "asset_impairment_loss",
        "fair_value_change_income",
    ]:
        if col in df.columns:
            df[col] = df[col].fillna(0)
    result = df.sort_index()
    _norm_income_cache[key] = result
    return result


def _normalize_balance(df: pd.DataFrame) -> pd.DataFrame:
    """标准化资产负债表字段。"""
    if df is None or df.empty:
        return pd.DataFrame()
    key = (_NS, _df_key(df), len(df))
    cached = _norm_balance_cache.get(key)
    if cached is not None:
        return cached
    df = df.copy()
    field_map = {
        "资产总计": "total_assets",
        "负债合计": "total_liabilities",
        "股东权益": "total_equity",
        "股东权益合计": "total_equity",
        "所有者权益合计": "total_equity",
        "归属于母公司股东权益合计": "equity_parent",
        "归属于母公司股东的权益": "equity_parent",
        "流动资产合计": "current_assets",
        "流动资产": "current_assets",
        "流动负债合计": "current_liabilities",
        "流动负债": "current_liabilities",
        "存货": "inventory",
        "应收账款": "accounts_receivable",
        "应付账款": "accounts_payable",
        "应收票据": "notes_receivable",
        "应付票据": "notes_payable",
        "预收账款": "advance_receipts",
        "合同负债": "contract_liability",
        "非流动负债合计": "non_current_liabilities",
        "非流动负债": "non_current_liabilities",
        "非流动资产合计": "non_current_assets",
        "预付账款": "prepayments",
        "预付款项": "prepayments",
        "长期借款": "long_term_debt",
        "应付债券": "bonds_payable",
        "货币资金": "cash_equivalents",
        "固定资产": "fixed_assets",
        "总股本": "total_shares",
        "资本公积金": "capital_reserve",
        "盈余公积金": "surplus_reserve",
        "未分配利润": "undistributed_profit",
        "应付职工薪酬": "employee_payable",
        "应交税费": "tax_payable",
    }
    for old, new in field_map.items():
        if old in df.columns:
            mapped = pd.to_numeric(df[old], errors="coerce")
            if new in df.columns:
                df[new] = df[new].fillna(mapped)
            else:
                df[new] = mapped
    for col in _FIN_BALANCE_EN_COLS:
        if col in df.columns and col not in df.columns.intersection(
            set(field_map.values())
        ):
            df[col] = pd.to_numeric(df[col], errors="coerce")
    result = df.sort_index()
    _norm_balance_cache[key] = result
    return result


def _normalize_cashflow(df: pd.DataFrame) -> pd.DataFrame:
    """标准化现金流量表字段。"""
    if df is None or df.empty:
        return pd.DataFrame()
    key = (_NS, _df_key(df), len(df))
    cached = _norm_cashflow_cache.get(key)
    if cached is not None:
        return cached
    df = df.copy()
    field_map = {
        "经营活动产生的现金流量净额": "operating_cash_flow",
        "销售商品、提供劳务收到的现金": "goods_sale_cash",
        "支付给职工以及为职工支付的现金": "employee_cash",
        "支付的各项税费": "tax_cash",
        "投资活动产生的现金流量净额": "invest_cash_flow",
        "筹资活动产生的现金流量净额": "financing_cash_flow",
        "现金及现金等价物净增加额": "net_increase_cash",
    }
    for old, new in field_map.items():
        if old in df.columns:
            df[new] = pd.to_numeric(df[old], errors="coerce")
    for en_col, norm_col in _FIN_CASHFLOW_MAP.items():
        if en_col in df.columns and norm_col not in df.columns:
            df[norm_col] = pd.to_numeric(df[en_col], errors="coerce")
    result = df.sort_index()
    _norm_cashflow_cache[key] = result
    return result
