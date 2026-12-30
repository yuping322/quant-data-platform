"""Deterministic query-time qfq/hfq adjustment.

The anchor is a property of the *snapshot*, not of the query window.  Anchoring
to the last row a query happened to return would mean the same trading day gets
different adjusted prices depending on the range asked for, which makes a
backtest irreproducible for no good reason.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from qdata.time_utils import parse_datetime_series

DEFAULT_FIELDS = ("open", "high", "low", "close", "pre_close")


def _to_datetime_safe(series: pd.Series) -> pd.Series:
    """Parse date-like Series safely, treating integer/float YYYYMMDD as dates."""
    dt = parse_datetime_series(series, errors="coerce")
    if getattr(dt.dt, "tz", None) is not None:
        dt = dt.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    return dt


def factor_anchor(factors: pd.DataFrame, mode: str, *, date_col: str = "date") -> str | None:
    """The snapshot-wide anchor date for an adjustment mode."""
    if factors.empty or date_col not in factors.columns:
        return None
    dates = _to_datetime_safe(factors[date_col]).dropna()
    if dates.empty:
        return None
    anchor = dates.max() if mode == "qfq" else dates.min()
    return anchor.strftime("%Y-%m-%d")


def apply_adjustment(
    prices: pd.DataFrame,
    factors: pd.DataFrame | None,
    mode: str,
    *,
    date_col: str = "date",
    instrument_col: str = "instrument_id",
    fields: tuple[str, ...] = DEFAULT_FIELDS,
    anchor_date: str | None = None,
) -> tuple[pd.DataFrame, str | None]:
    """Return adjusted prices and the anchor date actually used.

    An anchor of ``None`` means no adjustment was applied; the caller must
    surface that rather than presenting raw prices as adjusted ones.
    """
    result, anchor, _ = adjustment_with_coverage(
        prices, factors, mode, date_col=date_col, instrument_col=instrument_col,
        fields=fields, anchor_date=anchor_date,
    )
    return result, anchor


def adjustment_with_coverage(
    prices: pd.DataFrame,
    factors: pd.DataFrame | None,
    mode: str,
    *,
    date_col: str = "date",
    instrument_col: str = "instrument_id",
    fields: tuple[str, ...] = DEFAULT_FIELDS,
    anchor_date: str | None = None,
) -> tuple[pd.DataFrame, str | None, tuple[str, ...]]:
    """Never present an unadjustable row as a valid adjusted price."""
    if mode == "none" or prices.empty:
        return prices.copy(), None, ()
    if mode not in {"qfq", "hfq"}:
        raise ValueError(f"unsupported adjustment mode: {mode}")
    if factors is None or factors.empty:
        factors = prices

    names = (instrument_col, "symbol", "etf_code", "code", "ts_code")
    shared = next((c for c in names if c in prices and c in factors), None)
    key = shared or next((c for c in names if c in prices), None)
    factor_key = shared or next((c for c in names if c in factors), None)
    factor_col = next((c for c in ("adj_factor", "factor") if c in factors), None)

    def unavailable() -> tuple[pd.DataFrame, None, tuple[str, ...]]:
        empty = prices.copy()
        for name in fields:
            if name in empty:
                empty[name] = np.nan
        return empty, None, tuple(sorted(set(prices[key].astype(str)))) if key else ()

    if not key or not factor_key or not factor_col or date_col not in prices or date_col not in factors:
        return unavailable()

    anchor = anchor_date or factor_anchor(factors, mode, date_col=date_col)
    if anchor is None:
        return unavailable()

    tmp_factor_col = "__qdata_adj_factor__"
    tmp_order_col = "__qdata_orig_order__"

    f = factors[[factor_key, date_col, factor_col]].rename(columns={factor_key: key}).copy()
    f[key] = f[key].astype("string")
    f[date_col] = _to_datetime_safe(f[date_col])
    raw_factor = pd.to_numeric(f[factor_col], errors="coerce").astype("float64")
    raw_factor = raw_factor.where(np.isfinite(raw_factor) & (raw_factor > 0))
    f[tmp_factor_col] = raw_factor
    f = (
        f[[key, date_col, tmp_factor_col]]
        .dropna(subset=[key, date_col, tmp_factor_col])
        .drop_duplicates([key, date_col], keep="last")
        .sort_values([date_col, key], kind="mergesort")
        .reset_index(drop=True)
    )

    out = prices.copy()
    out[key] = out[key].astype("string")
    original_dates = out[date_col].to_numpy()
    out[tmp_order_col] = range(len(out))
    out[date_col] = _to_datetime_safe(out[date_col])

    # Causal backward as-of join against the full factor history so a missing
    # factor at the start of a query window inherits the prior factor on or
    # before date_col instead of leaking a future post-split factor backward.
    valid_dates = out[date_col].notna() & out[key].notna()
    left_valid = out.loc[valid_dates].sort_values([date_col, key, tmp_order_col], kind="mergesort")
    left_invalid = out.loc[~valid_dates].copy()
    left_invalid[tmp_factor_col] = np.nan

    if not left_valid.empty and not f.empty:
        # Ensure matching datetime resolution (ns) for merge_asof across pandas 2/3.
        left_valid = left_valid.copy()
        left_valid[date_col] = left_valid[date_col].astype("datetime64[ns]")
        f_join = f.copy()
        f_join[date_col] = f_join[date_col].astype("datetime64[ns]")
        merged_valid = pd.merge_asof(
            left_valid,
            f_join,
            on=date_col,
            by=key,
            direction="backward",
        )
    else:
        merged_valid = left_valid.copy()
        merged_valid[tmp_factor_col] = np.nan

    merged = (
        pd.concat([merged_valid, left_invalid], ignore_index=True)
        .sort_values(tmp_order_col, kind="mergesort")
        .reset_index(drop=True)
    )

    anchor_ts = pd.Timestamp(anchor)
    f_pos = f.sort_values(date_col, kind="mergesort")
    if mode == "qfq":
        # Prefer each instrument's last positive factor on or before anchor_ts so
        # suspended/delisted stocks still adjust continuously instead of getting ratio=1.0.
        on_or_before = f_pos.loc[f_pos[date_col] <= anchor_ts].groupby(key)[tmp_factor_col].last()
        fallback = f_pos.groupby(key)[tmp_factor_col].first()
        anchor_map = {**fallback.to_dict(), **on_or_before.to_dict()}
    else:
        on_or_after = f_pos.loc[f_pos[date_col] >= anchor_ts].groupby(key)[tmp_factor_col].first()
        fallback = f_pos.groupby(key)[tmp_factor_col].last()
        anchor_map = {**fallback.to_dict(), **on_or_after.to_dict()}
    anchor_series = pd.to_numeric(merged[key].map(anchor_map), errors="coerce").astype("float64")
    factor_vals = merged[tmp_factor_col].to_numpy(dtype=float)
    anchor_vals = anchor_series.to_numpy(dtype=float)
    valid = (
        np.isfinite(factor_vals)
        & np.isfinite(anchor_vals)
        & (factor_vals > 0)
        & (anchor_vals > 0)
    )
    ratio_arr = np.full(len(merged), np.nan, dtype=float)
    ratio_arr[valid] = factor_vals[valid] / anchor_vals[valid]
    ratio = pd.Series(ratio_arr, index=merged.index)

    for col in fields:
        if col in merged.columns:
            merged[col] = pd.to_numeric(merged[col], errors="coerce") * ratio
    merged = merged.drop(columns=[tmp_factor_col, tmp_order_col])
    merged[date_col] = original_dates
    missing = tuple(sorted(set(merged.loc[~valid, key].fillna("<missing>").astype(str))))
    merged[key] = prices[key].array
    return merged, anchor, missing


__all__ = ["DEFAULT_FIELDS", "apply_adjustment", "factor_anchor"]
