"""Data source comparison logic and configuration."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from .sources import FetchResult

# ---------------------------------------------------------------------------
# Comparison configuration
# ---------------------------------------------------------------------------


@dataclass
class FieldRule:
    """Tolerance rule for a single field during comparison."""

    abs_tol: float = 0.0
    rel_tol: float = 0.0
    skip: bool = False
    label: str = ""

    def within(self, a: float, b: float) -> bool:
        if self.skip:
            return True
        if np.isnan(a) and np.isnan(b):
            return True
        if np.isnan(a) or np.isnan(b):
            return False
        diff = abs(a - b)
        if diff <= self.abs_tol:
            return True
        max_abs = max(abs(a), abs(b), 1e-12)
        return (diff / max_abs) <= self.rel_tol


@dataclass
class Discrepancy:
    symbol: str = ""
    date: str = ""
    field: str = ""
    field_label: str = ""
    source_a: str = ""
    source_b: str = ""
    value_a: float = 0.0
    value_b: float = 0.0
    abs_diff: float = 0.0
    rel_diff: float = 0.0
    within_tolerance: bool = True


@dataclass
class ComparisonSummary:
    config: ComparisonConfig
    symbol: str
    source_results: dict[str, FetchResult]
    discrepancies: list[Discrepancy] = field(default_factory=list)
    total_checks: int = 0
    passed_checks: int = 0
    failed_checks: int = 0
    missing_data_count: int = 0
    not_comparable_reason: str | None = None

    @property
    def comparable(self) -> bool:
        """Whether at least 2 valid sources were actually compared."""
        return self.not_comparable_reason is None

    @property
    def pass_rate(self) -> float:
        if not self.comparable:
            return float("nan")
        valid_checks = self.total_checks - self.missing_data_count
        if self.total_checks == 0 or valid_checks <= 0:
            return float("nan")
        return self.passed_checks / valid_checks


class ComparisonConfig:
    method: str
    label: str
    fields: dict[str, FieldRule]
    index_col: str = "date"
    adjust_aware: bool = False

    def __init__(
        self,
        method: str,
        label: str,
        fields: dict[str, FieldRule],
        index_col: str = "date",
        adjust_aware: bool = False,
    ):
        self.method = method
        self.label = label
        self.fields = fields
        self.index_col = index_col
        self.adjust_aware = adjust_aware

    @classmethod
    def for_stock_daily(cls) -> ComparisonConfig:
        return cls(
            method="get_stock_daily",
            label="日线行情",
            adjust_aware=True,
            fields={
                "open": FieldRule(abs_tol=0.01, rel_tol=0.001, label="开盘价"),
                "high": FieldRule(abs_tol=0.01, rel_tol=0.001, label="最高价"),
                "low": FieldRule(abs_tol=0.01, rel_tol=0.001, label="最低价"),
                "close": FieldRule(abs_tol=0.01, rel_tol=0.001, label="收盘价"),
                "volume": FieldRule(rel_tol=0.01, label="成交量"),
                "amount": FieldRule(rel_tol=0.01, label="成交额"),
            },
        )

    @classmethod
    def for_valuation(cls) -> ComparisonConfig:
        return cls(
            method="get_valuation",
            label="估值数据",
            fields={
                "pe_ratio": FieldRule(rel_tol=0.05, label="PE(TTM)"),
                "pe_ttm": FieldRule(rel_tol=0.05, label="PE(TTM)"),
                "pb_ratio": FieldRule(rel_tol=0.03, label="PB"),
                "ps_ratio": FieldRule(rel_tol=0.05, label="PS(TTM)"),
                "ps_ttm": FieldRule(rel_tol=0.05, label="PS(TTM)"),
                "pcf_ratio": FieldRule(rel_tol=0.05, label="PCF(TTM)"),
                "pcf_ttm": FieldRule(rel_tol=0.05, label="PCF(TTM)"),
                "market_cap": FieldRule(rel_tol=0.03, label="总市值"),
                "circulating_market_cap": FieldRule(rel_tol=0.03, label="流通市值"),
                "peTTM": FieldRule(rel_tol=0.05, label="PE(TTM) [BS]"),
                "psTTM": FieldRule(rel_tol=0.05, label="PS(TTM) [BS]"),
            },
        )

    @classmethod
    def for_finance_indicators(cls) -> ComparisonConfig:
        return cls(
            method="get_finance_indicators",
            label="财务指标",
            fields={
                "roe": FieldRule(rel_tol=0.10, label="ROE"),
                "roa": FieldRule(rel_tol=0.10, label="ROA"),
                "gross_profit_margin": FieldRule(rel_tol=0.10, label="毛利率"),
                "net_profit_margin": FieldRule(rel_tol=0.10, label="净利率"),
                "debt_to_asset": FieldRule(rel_tol=0.05, label="资产负债率"),
                "current_ratio": FieldRule(rel_tol=0.10, label="流动比率"),
                "quick_ratio": FieldRule(rel_tol=0.10, label="速动比率"),
                "eps": FieldRule(rel_tol=0.10, label="基本每股收益"),
                "bps": FieldRule(rel_tol=0.10, label="每股净资产"),
                "revenue": FieldRule(rel_tol=0.10, label="营业总收入"),
                "net_profit": FieldRule(rel_tol=0.10, label="净利润"),
            },
        )

    @classmethod
    def for_money_flow(cls) -> ComparisonConfig:
        return cls(
            method="get_money_flow",
            label="资金流向",
            fields={
                "net_inflow": FieldRule(rel_tol=0.05, label="净流入"),
                "super_large_inflow": FieldRule(rel_tol=0.10, label="超大单净流入"),
                "large_inflow": FieldRule(rel_tol=0.10, label="大单净流入"),
                "medium_inflow": FieldRule(rel_tol=0.10, label="中单净流入"),
                "small_inflow": FieldRule(rel_tol=0.10, label="小单净流入"),
            },
        )

    @classmethod
    def for_index_daily(cls) -> ComparisonConfig:
        return cls(
            method="get_index_daily",
            label="指数日线",
            fields={
                "open": FieldRule(abs_tol=0.1, rel_tol=0.001, label="开盘价"),
                "high": FieldRule(abs_tol=0.1, rel_tol=0.001, label="最高价"),
                "low": FieldRule(abs_tol=0.1, rel_tol=0.001, label="最低价"),
                "close": FieldRule(abs_tol=0.1, rel_tol=0.001, label="收盘价"),
                "volume": FieldRule(rel_tol=0.01, label="成交量"),
                "amount": FieldRule(rel_tol=0.01, label="成交额"),
            },
        )

    @classmethod
    def for_north_money(cls) -> ComparisonConfig:
        return cls(
            method="get_north_money",
            label="北向资金",
            fields={
                "north_net_buy_amount": FieldRule(rel_tol=0.05, label="北向净买入"),
                "sh_net_buy_amount": FieldRule(rel_tol=0.05, label="沪股通净买入"),
                "sz_net_buy_amount": FieldRule(rel_tol=0.05, label="深股通净买入"),
                "sh_trade_amount": FieldRule(rel_tol=0.05, label="沪股通成交额"),
                "sz_trade_amount": FieldRule(rel_tol=0.05, label="深股通成交额"),
            },
        )

    @classmethod
    def for_margin_trading(cls) -> ComparisonConfig:
        return cls(
            method="get_margin_trading",
            label="融资融券",
            fields={
                "margin_balance": FieldRule(rel_tol=0.05, label="融资余额"),
                "margin_buy": FieldRule(rel_tol=0.10, label="融资买入额"),
                "short_balance": FieldRule(rel_tol=0.05, label="融券余额"),
                "short_sell_volume": FieldRule(rel_tol=0.10, label="融券卖出量"),
            },
        )

    @classmethod
    def for_industry_daily(cls) -> ComparisonConfig:
        return cls(
            method="get_industry_daily",
            label="行业日线",
            fields={
                "industry": FieldRule(abs_tol=0.01, rel_tol=0.001, label="行业指数"),
                "change_pct": FieldRule(rel_tol=0.05, label="涨跌幅"),
            },
        )

    @classmethod
    def for_dragon_tiger(cls) -> ComparisonConfig:
        return cls(
            method="get_dragon_tiger_list",
            label="龙虎榜",
            fields={
                "total_buy": FieldRule(rel_tol=0.10, label="总买入额"),
                "total_sell": FieldRule(rel_tol=0.10, label="总卖出额"),
                "net_buy": FieldRule(rel_tol=0.10, label="净买入额"),
                "buy_count": FieldRule(abs_tol=1, rel_tol=0.10, label="买入席位"),
                "sell_count": FieldRule(abs_tol=1, rel_tol=0.10, label="卖出席位"),
            },
        )

    @classmethod
    def for_fund_nav(cls) -> ComparisonConfig:
        return cls(
            method="get_fund_nav",
            label="基金净值",
            fields={
                "nav": FieldRule(rel_tol=0.01, label="单位净值"),
                "acc_nav": FieldRule(rel_tol=0.01, label="累计净值"),
                "nav_change_pct": FieldRule(rel_tol=0.05, label="净值涨跌幅"),
            },
        )


ALL_CONFIGS: dict[str, Callable[[], ComparisonConfig]] = {
    "stock_daily": ComparisonConfig.for_stock_daily,
    "valuation": ComparisonConfig.for_valuation,
    "finance_indicators": ComparisonConfig.for_finance_indicators,
    "money_flow": ComparisonConfig.for_money_flow,
    "index_daily": ComparisonConfig.for_index_daily,
    "north_money": ComparisonConfig.for_north_money,
    "margin_trading": ComparisonConfig.for_margin_trading,
    "industry_daily": ComparisonConfig.for_industry_daily,
    "dragon_tiger": ComparisonConfig.for_dragon_tiger,
    "fund_nav": ComparisonConfig.for_fund_nav,
}


# ---------------------------------------------------------------------------
# Comparison logic
# ---------------------------------------------------------------------------


def align_dataframes(
    results: dict[str, FetchResult],
) -> dict[str, pd.DataFrame]:
    aligned: dict[str, pd.DataFrame] = {}
    for src, res in results.items():
        if res.data is not None and not res.data.empty:
            df = res.data.copy()
            if isinstance(df.index, pd.DatetimeIndex):
                df = df.reset_index()
            aligned[src] = df
    return aligned


def compare_field(
    a: float,
    b: float,
    rule: FieldRule,
) -> tuple[float, float, bool]:
    try:
        if isinstance(a, (pd.Series, pd.DataFrame)) or isinstance(
            b, (pd.Series, pd.DataFrame)
        ):
            return float("nan"), 1.0, False
        if np.isnan(a) and np.isnan(b):
            return 0.0, 0.0, True
        if np.isnan(a) or np.isnan(b):
            return abs(a - b), 1.0, False
        abs_diff = abs(a - b)
        max_abs = max(abs(a), abs(b), 1e-12)
        rel_diff = abs_diff / max_abs
        within = rule.within(a, b)
        return abs_diff, rel_diff, within
    except Exception:
        return float("nan"), 1.0, False


def _find_date_col(df: pd.DataFrame) -> str | None:
    for col in ["date", "日期", "trade_date", "交易日"]:
        if col in df.columns:
            return col
    if isinstance(df.index, pd.DatetimeIndex):
        df.reset_index(inplace=True)
        return "date" if "date" in df.columns else df.index.name or "index"
    return None


def _to_float(v: Any) -> float:
    try:
        if isinstance(v, (pd.Series, pd.DataFrame)):
            return float("nan")
        return float(v)
    except (TypeError, ValueError):
        return float("nan")


def compare_sources(
    results: dict[str, FetchResult],
    config: ComparisonConfig,
    symbol: str = "",
) -> ComparisonSummary:
    summary = ComparisonSummary(
        config=config,
        symbol=symbol,
        source_results=results,
    )

    aligned = align_dataframes(results)
    source_names = list(aligned.keys())
    if len(source_names) < 2:
        failed_parts = []
        for src, res in results.items():
            if src not in aligned:
                err = getattr(res, "error", None) or "empty"
                failed_parts.append(f"{src}({err})")
        failed_desc = ", ".join(failed_parts) if failed_parts else "none"
        summary.not_comparable_reason = (
            f"可用源不足 2 个 (有效: {source_names}; 不可用/空: {failed_desc})"
        )
        return summary

    for i in range(len(source_names)):
        for j in range(i + 1, len(source_names)):
            sa, sb = source_names[i], source_names[j]
            df_a, df_b = aligned[sa], aligned[sb]

            date_col_a = _find_date_col(df_a)
            date_col_b = _find_date_col(df_b)
            if date_col_a is None or date_col_b is None:
                continue

            from ._layout import coerce_to_date

            left = df_a.copy()
            right = df_b.copy()
            left["_cmp_date"] = left[date_col_a].map(
                lambda v: d.isoformat() if (d := coerce_to_date(v)) is not None else str(v)
            )
            right["_cmp_date"] = right[date_col_b].map(
                lambda v: d.isoformat() if (d := coerce_to_date(v)) is not None else str(v)
            )
            left = left.drop_duplicates(subset=["_cmp_date"], keep="last")
            right = right.drop_duplicates(subset=["_cmp_date"], keep="last")

            merged = left.merge(
                right,
                on="_cmp_date",
                suffixes=(f"_{sa}", f"_{sb}"),
                how="outer",
                indicator=True,
            )

            for _, row in merged.iterrows():
                date_val = str(row["_cmp_date"]) if pd.notna(row["_cmp_date"]) else "?"

                for field_name, rule in config.fields.items():
                    col_a = f"{field_name}_{sa}"
                    col_b = f"{field_name}_{sb}"
                    if col_a not in merged.columns or col_b not in merged.columns:
                        continue
                    val_a = row.get(col_a, np.nan)
                    val_b = row.get(col_b, np.nan)
                    if pd.isna(val_a) and pd.isna(val_b):
                        continue

                    f_a, f_b = _to_float(val_a), _to_float(val_b)
                    is_missing = np.isnan(f_a) != np.isnan(f_b)
                    abs_diff, rel_diff, within = compare_field(
                        f_a,
                        f_b,
                        rule,
                    )
                    summary.total_checks += 1
                    if is_missing:
                        summary.missing_data_count += 1
                    elif within:
                        summary.passed_checks += 1
                    else:
                        summary.failed_checks += 1

                    summary.discrepancies.append(
                        Discrepancy(
                            symbol=symbol,
                            date=date_val,
                            field=field_name,
                            field_label=rule.label or field_name,
                            source_a=sa,
                            source_b=sb,
                            value_a=f_a,
                            value_b=f_b,
                            abs_diff=abs_diff,
                            rel_diff=rel_diff,
                            within_tolerance=within or is_missing,
                        )
                    )

    return summary
