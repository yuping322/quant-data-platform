"""Single Source of Truth for DataFrame-level data quality rules.

Layer 1 canonical rule kernel — depends only on `qdata.contracts.market_rules` and
standard data libraries (zero legacy imports).
Consumed uniformly by:
  - `qdata.quality.gates` (ingestion & migration gates)
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from qdata.contracts.market_rules import (
    AMOUNT_MIN_YUAN,
    MARKET_CAP_MIN_YUAN,
    MIN_VALID_DATE_STR,
    VOLUME_MIN_SHARES,
)
from qdata.time_utils import parse_datetime_series, shanghai_today

OHLCV_TABLES: frozenset[str] = frozenset(
    {
        "stock_daily",
        "stock_weekly",
        "stock_monthly",
        "stock_minute",
        "index_daily",
        "index_weekly",
        "index_monthly",
        "index_minute",
        "index_spot",
        "etf_hist",
        "industry_daily",
        "commodity_futures_daily",
        "convert_bond_hist",
        "option_daily",
    }
)
FINANCIAL_PIT_TABLES: frozenset[str] = frozenset(
    {
        "financial_income",
        "financial_balance",
        "financial_cashflow",
        "fina_indicator",
        "income_detailed",
        "balance_detailed",
        "cashflow_detailed",
        "finance_indicators",
    }
)
# Tables whose `close` is denominated in RMB/share (index/industry `close` is in index points).
SHARE_PRICED_OHLCV_TABLES: frozenset[str] = frozenset({"stock_daily", "etf_hist"})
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
    ("amount", AMOUNT_MIN_YUAN, "amount < 1 元, 疑似单位错误 (分/厘)"),
    ("volume", VOLUME_MIN_SHARES, "volume < 100 股, 疑似手→股未换算"),
    ("market_cap", MARKET_CAP_MIN_YUAN, "market_cap < 1e8 元, 疑似万元→元未换算"),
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
                                detail=(
                                    f"OHLCV invariant violated: {pcol} outside "
                                    f"[low, high] on {bad_env} rows"
                                ),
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
        if table in SHARE_PRICED_OHLCV_TABLES and {"close", "volume", "amount"}.issubset(num_cols):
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

    # 2b. ETF split/dividend unadjusted gap guard & adj_factor sanity
    if table == "etf_hist":
        if "adj_factor" in df.columns:
            af = pd.to_numeric(df["adj_factor"], errors="coerce")
            bad_af_inf = int(np.isinf(af.to_numpy(dtype=float, na_value=np.nan)).sum())
            if bad_af_inf > 0:
                issues.append(
                    ValueRuleIssue(
                        code="infinite_adj_factor",
                        severity="critical",
                        detail=f"Non-finite (+/-inf) adj_factor on {bad_af_inf} rows",
                        affected_rows=bad_af_inf,
                        column="adj_factor",
                    )
                )
            bad_af_nonpos = int((af <= 0).sum())
            if bad_af_nonpos > 0:
                issues.append(
                    ValueRuleIssue(
                        code="non_positive_adj_factor",
                        severity="critical",
                        detail=f"Non-positive adj_factor on {bad_af_nonpos} rows",
                        affected_rows=bad_af_nonpos,
                        column="adj_factor",
                    )
                )
        elif {"close", "pre_close", "date"}.issubset(df.columns):
            code_col = (
                "etf_code"
                if "etf_code" in df.columns
                else ("symbol" if "symbol" in df.columns else None)
            )
            if code_col is not None and len(df) >= 2:
                tmp = df[[code_col, "date", "close", "pre_close"]].copy()
                tmp["_c"] = pd.to_numeric(tmp["close"], errors="coerce")
                tmp["_pc"] = pd.to_numeric(tmp["pre_close"], errors="coerce")
                tmp = tmp.sort_values([code_col, "date"], kind="mergesort")
                prev_c = tmp.groupby(code_col, sort=False)["_c"].shift(1)
                valid = (prev_c > 0) & (tmp["_pc"] > 0) & np.isfinite(prev_c) & np.isfinite(tmp["_pc"])
                if valid.any():
                    rel_gap = (tmp.loc[valid, "_pc"] - prev_c.loc[valid]).abs() / prev_c.loc[valid]
                    n_gaps = int((rel_gap > 0.01).sum())
                else:
                    n_gaps = 0
                if n_gaps > 0:
                    issues.append(
                        ValueRuleIssue(
                            code="etf_missing_adj_factor_on_split",
                            severity="warning",
                            detail=(
                                f"etf_hist has {n_gaps} ex-div/split jump rows "
                                "(|pre_close - prev_close|/prev_close > 1%) without adj_factor; "
                                "use compute_etf_hfq_adj_factor() for total-return HFQ"
                            ),
                            affected_rows=n_gaps,
                            column="pre_close",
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
                        detail=(
                            f"unit anomaly: stock_valuation.market_cap median={med:.2f} "
                            "looks like 万元 instead of 元"
                        ),
                        affected_rows=len(mc),
                        column="market_cap",
                    )
                )

    # 3b. adj_factor table sanity (must be strictly positive and finite)
    if table == "adj_factor" and "adj_factor" in df.columns:
        af = pd.to_numeric(df["adj_factor"], errors="coerce")
        bad_af_inf = int(np.isinf(af.to_numpy(dtype=float, na_value=np.nan)).sum())
        if bad_af_inf > 0:
            issues.append(
                ValueRuleIssue(
                    code="infinite_adj_factor",
                    severity="critical",
                    detail=f"Non-finite (+/-inf) adj_factor on {bad_af_inf} rows",
                    affected_rows=bad_af_inf,
                    column="adj_factor",
                )
            )
        bad_af_nonpos = int((af <= 0).sum())
        if bad_af_nonpos > 0:
            issues.append(
                ValueRuleIssue(
                    code="non_positive_adj_factor",
                    severity="critical",
                    detail=f"Non-positive adj_factor on {bad_af_nonpos} rows",
                    affected_rows=bad_af_nonpos,
                    column="adj_factor",
                )
            )

    # 4. Financial PIT date integrity (pub_date/ann_date non-null and >= report_date)
    if table in FINANCIAL_PIT_TABLES:
        pub_col = (
            "pub_date"
            if "pub_date" in df.columns
            else ("ann_date" if "ann_date" in df.columns else None)
        )
        if pub_col is not None:
            pub_dt = parse_datetime_series(df[pub_col], errors="coerce")
            n_null_pub = int(pub_dt.isna().sum())
            if n_null_pub > 0:
                issues.append(
                    ValueRuleIssue(
                        code="financial_null_pub_date",
                        severity="critical",
                        detail=(
                            f"PIT violation on {table!r}: {pub_col} is null/unparseable "
                            f"on {n_null_pub} rows"
                        ),
                        affected_rows=n_null_pub,
                        column=pub_col,
                    )
                )
            if "report_date" in df.columns:
                rep_dt = parse_datetime_series(df["report_date"], errors="coerce")
                bad_pit = int((pub_dt.notna() & rep_dt.notna() & (pub_dt < rep_dt)).sum())
                if bad_pit > 0:
                    issues.append(
                        ValueRuleIssue(
                            code="financial_pub_before_report_date",
                            severity="critical",
                            detail=(
                                f"PIT violation on {table!r}: {pub_col} < report_date "
                                f"on {bad_pit} rows"
                            ),
                            affected_rows=bad_pit,
                            column=pub_col,
                        )
                    )

    # 5. Global non-finite (+/-inf) guard across all numeric float columns
    already_inf_cols = {
        vi.column for vi in issues if vi.column and vi.code.startswith("infinite_")
    }
    for col in df.columns:
        if col in already_inf_cols:
            continue
        ser = df[col]
        if pd.api.types.is_float_dtype(ser):
            arr = ser.to_numpy(dtype=float, na_value=np.nan)
            bad_inf = int(np.isinf(arr).sum())
            if bad_inf > 0:
                issues.append(
                    ValueRuleIssue(
                        code=f"infinite_{col}",
                        severity="critical",
                        detail=f"Non-finite (+/-inf) value in column {col!r} on {bad_inf} rows",
                        affected_rows=bad_inf,
                        column=col,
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
                detail=f"主键列缺失: {missing}",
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
                detail=f"主键列 {present} 存在空值, 这些行会被丢弃",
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
    dates = parse_datetime_series(df[date_col], errors="coerce")
    if dates.isna().all():
        return []
    issues: list[ValueRuleIssue] = []
    min_date = pd.Timestamp(MIN_VALID_DATE_STR)
    tomorrow = pd.Timestamp(shanghai_today()) + pd.Timedelta(days=1)
    n_future = int((dates > tomorrow).sum())
    n_ancient = int((dates < min_date).sum())
    if n_future > 0:
        issues.append(
            ValueRuleIssue(
                code="date_out_of_range",
                severity="warning",
                detail=f"{date_col} 晚于 {tomorrow.date()} (未来日期)",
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


def compute_etf_hfq_adj_factor(
    df: pd.DataFrame,
    *,
    code_col: str | None = None,
    date_col: str = "date",
    noise_tol: float = 1e-5,
) -> pd.Series:
    """Compute exact cumulative total-return HFQ `adj_factor` for `etf_hist` from `close` & `pre_close`.

    On an ex-dividend or split day t, the exchange adjusts `pre_close_t` so that
    `close_t / pre_close_t` equals the true total return, whereas `close_t / close_{t-1}`
    contains the ex-div/split price jump. The single-day adjustment step is:
        k_t = close_{t-1} / pre_close_t  (snapped to 1.0 if |k_t - 1.0| < noise_tol)
    and `adj_factor_t = prod_{s <= t} k_s` guarantees:
        (close_t * adj_factor_t) / (close_{t-1} * adj_factor_{t-1}) == close_t / pre_close_t.
    """
    if df.empty:
        return pd.Series(dtype="float64", index=df.index, name="adj_factor")
    if code_col is None:
        if "etf_code" in df.columns:
            code_col = "etf_code"
        elif "symbol" in df.columns:
            code_col = "symbol"
        else:
            raise KeyError("DataFrame must contain 'etf_code' or 'symbol' column")
    if not {"close", "pre_close", date_col}.issubset(df.columns):
        raise KeyError(f"DataFrame must contain 'close', 'pre_close', and {date_col!r} columns")

    work = pd.DataFrame(
        {
            "_orig_idx": np.arange(len(df)),
            "_code": df[code_col].to_numpy(),
            "_date": parse_datetime_series(df[date_col], errors="coerce"),
            "_c": pd.to_numeric(df["close"], errors="coerce").to_numpy(dtype=float),
            "_pc": pd.to_numeric(df["pre_close"], errors="coerce").to_numpy(dtype=float),
        }
    )
    work = work.sort_values(["_code", "_date", "_orig_idx"], kind="mergesort")
    prev_c = work.groupby("_code", sort=False)["_c"].shift(1)
    valid = (prev_c > 0) & (work["_pc"] > 0) & np.isfinite(prev_c) & np.isfinite(work["_pc"])
    step = pd.Series(1.0, index=work.index, dtype="float64")
    raw_ratio = prev_c[valid] / work.loc[valid, "_pc"]
    raw_ratio = raw_ratio.where((raw_ratio - 1.0).abs() >= noise_tol, 1.0)
    step.loc[valid] = raw_ratio
    work["_af"] = step.groupby(work["_code"], sort=False).cumprod()
    work = work.sort_values("_orig_idx", kind="mergesort")
    return pd.Series(work["_af"].to_numpy(dtype=float), index=df.index, name="adj_factor")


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
    "FINANCIAL_PIT_TABLES",
    "OHLCV_TABLES",
    "SHARE_PRICED_OHLCV_TABLES",
    "ValueRuleIssue",
    "check_date_bounds",
    "check_frame_value_sanity",
    "check_primary_key_duplicates",
    "check_primary_key_integrity",
    "check_unit_ratios",
    "compute_etf_hfq_adj_factor",
    "evaluate_frame",
]
