"""Single Source of Truth for DataFrame-level data quality rules.

Layer 1 canonical rule kernel — depends only on `qdata.core.market_rules` and
standard data libraries (zero imports from `qdata.data_quality` or `qdata.core.store`).
Consumed uniformly by:
  - `qdata.quality.gates` (ingestion & migration gates)
  - `qdata.core.store.quality_gate` & `normalize` (write-time gates)
  - `qdata.data_quality` (`audit`, `contract_guard`, `recent_range`, `value_rules`)
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from qdata.core.market_rules import (
    AMOUNT_MIN_YUAN,
    MARKET_CAP_MIN_YUAN,
    MIN_VALID_DATE_STR,
    VOLUME_MIN_SHARES,
)

OHLCV_TABLES: frozenset[str] = frozenset(
    {"stock_daily", "index_daily", "etf_hist", "industry_daily"}
)
CRITICAL_NON_ALL_NULL_COLS: dict[str, tuple[str, ...]] = {
    "stock_daily": ("close", "open", "high", "low", "volume"),
    "index_daily": ("close",),
    "etf_hist": ("close",),
    "industry_daily": ("close",),
    "stock_valuation": ("market_cap",),
    "adj_factor": ("adj_factor",),
    "financial_income": ("total_revenue", "net_profit"),
    "financial_balance": ("total_assets",),
    "financial_cashflow": ("operating_cf",),
    "fina_indicator": ("roe",),
}

_UNIT_HEURISTICS: tuple[tuple[str, float, str], ...] = (
    ("amount", AMOUNT_MIN_YUAN, "amount < 1 元，疑似单位错误（分/厘）"),
    ("volume", VOLUME_MIN_SHARES, "volume < 100 股，疑似手→股未换算"),
    ("market_cap", MARKET_CAP_MIN_YUAN, "market_cap < 1e8 元，疑似万元→元未换算"),
)


@dataclass(frozen=True)
class ValueRuleIssue:
    code: str
    severity: str  # "critical" | "warning" | "info"
    detail: str
    affected_rows: int = 0
    column: str | None = None


def check_frame_value_sanity(
    table: str,
    df: pd.DataFrame,
    *,
    allow_empty: bool = False,
) -> list[ValueRuleIssue]:
    """Validate domain-level value invariants on a DataFrame."""
    issues: list[ValueRuleIssue] = []

    if df.empty:
        if not allow_empty:
            issues.append(
                ValueRuleIssue(
                    code="empty_frame",
                    severity="critical",
                    detail=f"Table {table!r} frame is empty (0 rows)",
                    affected_rows=0,
                )
            )
        return issues

    # 1. Critical metric columns must not be 100% NaN
    for col in CRITICAL_NON_ALL_NULL_COLS.get(table, ()):
        if col in df.columns and df[col].isna().all():
            issues.append(
                ValueRuleIssue(
                    code="all_null_metric",
                    severity="critical",
                    detail=f"Critical column {col!r} is 100% NaN ({len(df)} rows)",
                    affected_rows=len(df),
                    column=col,
                )
            )

    # 2. OHLCV physical invariants
    if table in OHLCV_TABLES or {"high", "low", "close"}.issubset(df.columns):
        num_cols: dict[str, pd.Series] = {}
        for c in ("open", "high", "low", "close", "volume", "amount"):
            if c in df.columns:
                s = pd.to_numeric(df[c], errors="coerce")
                num_cols[c] = s
                bad_inf = int(np.isinf(s.to_numpy(dtype=float, na_value=np.nan)).sum())
                if bad_inf > 0:
                    issues.append(
                        ValueRuleIssue(
                            code=f"infinite_{c}",
                            severity="critical",
                            detail=f"OHLCV invariant violated: non-finite (+/-inf) {c} on {bad_inf} rows",
                            affected_rows=bad_inf,
                            column=c,
                        )
                    )
        if "high" in num_cols and "low" in num_cols:
            bad_hl = int((num_cols["high"] < num_cols["low"]).sum())
            if bad_hl > 0:
                issues.append(
                    ValueRuleIssue(
                        code="ohlcv_high_lt_low",
                        severity="critical",
                        detail=f"OHLCV invariant violated: high < low on {bad_hl} rows",
                        affected_rows=bad_hl,
                        column="high",
                    )
                )
        if "close" in num_cols:
            bad_close = int((num_cols["close"] <= 0).sum())
            if bad_close > 0:
                issues.append(
                    ValueRuleIssue(
                        code="ohlcv_non_positive_close",
                        severity="critical",
                        detail=f"OHLCV invariant violated: close <= 0 on {bad_close} rows",
                        affected_rows=bad_close,
                        column="close",
                    )
                )
        for pcol in ("open", "high", "low"):
            if pcol in num_cols:
                bad_p = int((num_cols[pcol] <= 0).sum())
                if bad_p > 0:
                    issues.append(
                        ValueRuleIssue(
                            code=f"ohlcv_non_positive_{pcol}",
                            severity="critical",
                            detail=f"OHLCV invariant violated: {pcol} <= 0 on {bad_p} rows",
                            affected_rows=bad_p,
                            column=pcol,
                        )
                    )
        if "high" in num_cols and "low" in num_cols:
            for pcol in ("open", "close"):
                if pcol in num_cols:
                    bad_env = int(
                        ((num_cols[pcol] > num_cols["high"]) | (num_cols[pcol] < num_cols["low"])).sum()
                    )
                    if bad_env > 0:
                        issues.append(
                            ValueRuleIssue(
                                code=f"ohlcv_{pcol}_outside_range",
                                severity="warning",
                                detail=f"OHLCV invariant violated: {pcol} outside [low, high] on {bad_env} rows",
                                affected_rows=bad_env,
                                column=pcol,
                            )
                        )
        for vcol in ("volume", "amount"):
            if vcol in num_cols:
                bad_neg = int((num_cols[vcol] < 0).sum())
                if bad_neg > 0:
                    issues.append(
                        ValueRuleIssue(
                            code=f"negative_{vcol}",
                            severity="critical",
                            detail=f"Negative {vcol} on {bad_neg} rows",
                            affected_rows=bad_neg,
                            column=vcol,
                        )
                    )
        # Cross-field implied-VWAP unit check: canonical 元/股 has amount/(close*volume) ≈ 1.0
        # Tushare raw 千元/手 yields ≈ 0.10; 元/手 yields ≈ 100; 千元/股 yields ≈ 0.001
        if {"close", "volume", "amount"}.issubset(num_cols):
            sub_mask = (
                (num_cols["close"] > 0)
                & (num_cols["volume"] > 0)
                & (num_cols["amount"] > 0)
                & np.isfinite(num_cols["close"].to_numpy(dtype=float, na_value=np.nan))
                & np.isfinite(num_cols["volume"].to_numpy(dtype=float, na_value=np.nan))
                & np.isfinite(num_cols["amount"].to_numpy(dtype=float, na_value=np.nan))
            )
            if "adjust" in df.columns:
                none_mask = df["adjust"].astype(str).str.lower() == "none"
                if (sub_mask & none_mask).any():
                    sub_mask = sub_mask & none_mask
            if int(sub_mask.sum()) >= 3:
                ratios = (
                    num_cols["amount"][sub_mask]
                    / (num_cols["close"][sub_mask] * num_cols["volume"][sub_mask])
                )
                med_ratio = float(ratios.median())
                if 0.05 <= med_ratio <= 0.20:
                    issues.append(
                        ValueRuleIssue(
                            code="ohlcv_unit_mismatch",
                            severity="warning",
                            detail=(
                                f"OHLCV unit anomaly: median(amount/(close*volume))={med_ratio:.4f} "
                                "(~0.10, looks like Tushare 千元/手 instead of canonical 元/股)"
                            ),
                            affected_rows=int(sub_mask.sum()),
                            column="amount",
                        )
                    )
                elif med_ratio < 0.50 or med_ratio > 2.00:
                    issues.append(
                        ValueRuleIssue(
                            code="ohlcv_unit_mismatch",
                            severity="warning",
                            detail=(
                                f"OHLCV unit anomaly: median(amount/(close*volume))={med_ratio:.4f} "
                                "(expected ~1.0 for canonical 元/股)"
                            ),
                            affected_rows=int(sub_mask.sum()),
                            column="amount",
                        )
                    )

    # 3. stock_valuation unit sanity (canonical market_cap is in 元; A-share median ~5e9-5e10 元)
    if table == "stock_valuation" and "market_cap" in df.columns:
        mc_raw = pd.to_numeric(df["market_cap"], errors="coerce")
        bad_inf_mc = int(np.isinf(mc_raw.to_numpy(dtype=float, na_value=np.nan)).sum())
        if bad_inf_mc > 0:
            issues.append(
                ValueRuleIssue(
                    code="infinite_market_cap",
                    severity="critical",
                    detail=f"Non-finite (+/-inf) market_cap on {bad_inf_mc} rows",
                    affected_rows=bad_inf_mc,
                    column="market_cap",
                )
            )
        mc = mc_raw.replace([np.inf, -np.inf], np.nan).dropna()
        if not mc.empty:
            bad_neg = int((mc <= 0).sum())
            if bad_neg > 0:
                issues.append(
                    ValueRuleIssue(
                        code="non_positive_market_cap",
                        severity="critical",
                        detail=f"Non-positive market_cap on {bad_neg} rows",
                        affected_rows=bad_neg,
                        column="market_cap",
                    )
                )
            med = float(mc.median())
            if 0 < med < MARKET_CAP_MIN_YUAN:
                issues.append(
                    ValueRuleIssue(
                        code="market_cap_unit_mismatch",
                        severity="warning",
                        detail=f"unit anomaly: stock_valuation.market_cap median={med:.2f} looks like 万元 instead of 元",
                        affected_rows=len(mc),
                        column="market_cap",
                    )
                )

    return issues


def check_primary_key_integrity(
    table: str,
    df: pd.DataFrame,
    pk_cols: list[str] | tuple[str, ...],
    *,
    check_missing: bool = True,
    check_nulls: bool = True,
) -> list[ValueRuleIssue]:
    """Check primary-key column presence, nulls, and duplicates (dividend-aware)."""
    if df.empty or not pk_cols:
        return []
    issues: list[ValueRuleIssue] = []
    missing = [c for c in pk_cols if c not in df.columns]
    if missing and check_missing:
        issues.append(
            ValueRuleIssue(
                code="pk_missing_column",
                severity="critical",
                detail=f"主键列缺失：{missing}",
                affected_rows=len(missing),
                column=missing[0],
            )
        )
    present = [c for c in pk_cols if c in df.columns]
    if not present:
        return issues

    sub = df
    if table == "dividend" and "ex_date" in present:
        sub = df[df["ex_date"].notna()]
        if sub.empty:
            return issues

    null_mask = sub[present].isna().any(axis=1)
    n_null = int(null_mask.sum())
    if n_null > 0 and check_nulls:
        issues.append(
            ValueRuleIssue(
                code="pk_null",
                severity="critical",
                detail=f"主键列 {present} 存在空值，这些行会被丢弃",
                affected_rows=n_null,
                column=",".join(present),
            )
        )

    valid = sub.loc[~null_mask, present] if check_nulls else sub[present]
    if len(present) == len(pk_cols) and not valid.empty:
        dup_count = int(valid.duplicated(subset=present, keep="first").sum())
        if dup_count > 0:
            issues.append(
                ValueRuleIssue(
                    code="duplicate_primary_key",
                    severity="critical",
                    detail=f"Duplicate PK {present} on {dup_count} rows",
                    affected_rows=dup_count,
                    column=",".join(present),
                )
            )
    return issues


def check_primary_key_duplicates(
    table: str,
    df: pd.DataFrame,
    pk_cols: list[str] | tuple[str, ...],
) -> list[ValueRuleIssue]:
    """Detect duplicate primary keys on a DataFrame (with dividend ex_date special handling)."""
    return check_primary_key_integrity(
        table,
        df,
        pk_cols,
        check_missing=False,
        check_nulls=False,
    )


def check_date_bounds(
    df: pd.DataFrame,
    *,
    date_col: str = "date",
) -> list[ValueRuleIssue]:
    """Detect future (> tomorrow) or ancient (< 1990-01-01) dates on a DataFrame."""
    if df.empty or date_col not in df.columns:
        return []
    dates = pd.to_datetime(df[date_col], errors="coerce")
    if dates.isna().all():
        return []
    issues: list[ValueRuleIssue] = []
    min_date = pd.Timestamp(MIN_VALID_DATE_STR)
    tomorrow = pd.Timestamp.now().normalize() + pd.Timedelta(days=1)
    n_future = int((dates > tomorrow).sum())
    n_ancient = int((dates < min_date).sum())
    if n_future > 0:
        issues.append(
            ValueRuleIssue(
                code="date_out_of_range",
                severity="warning",
                detail=f"{date_col} 晚于 {tomorrow.date()}（未来日期）",
                affected_rows=n_future,
                column=date_col,
            )
        )
    if n_ancient > 0:
        issues.append(
            ValueRuleIssue(
                code="date_out_of_range",
                severity="warning",
                detail=f"{date_col} 早于 {min_date.date()}",
                affected_rows=n_ancient,
                column=date_col,
            )
        )
    return issues


def check_unit_ratios(
    df: pd.DataFrame,
    *,
    min_fraction: float = 0.05,
) -> list[ValueRuleIssue]:
    """Flag columns where positive values fall below canonical unit floors."""
    if df.empty:
        return []
    n = len(df)
    issues: list[ValueRuleIssue] = []
    for col, floor, msg in _UNIT_HEURISTICS:
        if col not in df.columns:
            continue
        vals = pd.to_numeric(df[col], errors="coerce")
        n_bad = int(((vals > 0) & (vals < floor)).sum())
        if n_bad > 0 and n_bad > n * min_fraction:
            issues.append(
                ValueRuleIssue(
                    code="unit_suspect",
                    severity="warning",
                    detail=msg,
                    affected_rows=n_bad,
                    column=col,
                )
            )
    return issues


def evaluate_frame(
    table: str,
    df: pd.DataFrame,
    *,
    primary_key: list[str] | tuple[str, ...] | None = None,
    allow_empty: bool = False,
    include_date_bounds: bool = False,
    include_unit_ratios: bool = False,
) -> list[ValueRuleIssue]:
    """Unified single entry point for DataFrame-level quality evaluation."""
    issues = check_frame_value_sanity(table, df, allow_empty=allow_empty)
    if df.empty:
        return issues
    if primary_key:
        issues.extend(check_primary_key_integrity(table, df, primary_key))
    if include_date_bounds:
        issues.extend(check_date_bounds(df))
    if include_unit_ratios:
        issues.extend(check_unit_ratios(df))
    return issues


__all__ = [
    "CRITICAL_NON_ALL_NULL_COLS",
    "OHLCV_TABLES",
    "ValueRuleIssue",
    "check_date_bounds",
    "check_frame_value_sanity",
    "check_primary_key_duplicates",
    "check_primary_key_integrity",
    "check_unit_ratios",
    "evaluate_frame",
]
