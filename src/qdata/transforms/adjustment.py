"""Deterministic query-time qfq/hfq adjustment.

The anchor is a property of the *snapshot*, not of the query window.  Anchoring
to the last row a query happened to return would mean the same trading day gets
different adjusted prices depending on the range asked for, which makes a
backtest irreproducible for no good reason.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

DEFAULT_FIELDS = ("open", "high", "low", "close", "pre_close")


def _to_datetime_safe(series: pd.Series) -> pd.Series:
    """Parse date-like Series safely, treating integer/float YYYYMMDD as dates."""
    raw = series
    if pd.api.types.is_integer_dtype(raw) or pd.api.types.is_float_dtype(raw):
        non_na = raw.dropna()
        if (
            not non_na.empty
            and (non_na % 1 == 0).all()
            and ((non_na >= 19000101) & (non_na <= 21991231)).all()
        ):
            raw = raw.map(lambda v: f"{int(v)}" if pd.notna(v) else None).astype("string")
            return pd.to_datetime(raw, format="%Y%m%d", errors="coerce")
    return pd.to_datetime(raw, errors="coerce")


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
    factors: pd.DataFrame,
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
    if mode == "none" or prices.empty:
        return prices.copy(), None
    if mode not in {"qfq", "hfq"}:
        raise ValueError(f"unsupported adjustment mode: {mode}")
    if factors is None or factors.empty:
        return prices.copy(), None

    key = next(
        (
            c
            for c in (instrument_col, "symbol", "etf_code", "code", "ts_code")
            if c in prices.columns and c in factors.columns
        ),
        None,
    )
    if key is None or date_col not in prices.columns or date_col not in factors.columns:
        return prices.copy(), None
    factor_col = next((c for c in ("adj_factor", "factor") if c in factors.columns), None)
    if factor_col is None:
        return prices.copy(), None

    anchor = anchor_date or factor_anchor(factors, mode, date_col=date_col)
    if anchor is None:
        return prices.copy(), None

    tmp_factor_col = "__qdata_adj_factor__"
    tmp_order_col = "__qdata_orig_order__"

    f = factors[[key, date_col, factor_col]].copy()
    f[date_col] = _to_datetime_safe(f[date_col])
    raw_factor = pd.to_numeric(f[factor_col], errors="coerce").astype("float64")
    raw_factor = raw_factor.where(np.isfinite(raw_factor))
    f[tmp_factor_col] = raw_factor
    f = (
        f[[key, date_col, tmp_factor_col]]
        .dropna(subset=[date_col])
        .drop_duplicates([key, date_col], keep="last")
        .sort_values([key, date_col])
    )

    out = prices.copy()
    original_dates = out[date_col].to_numpy()
    out[tmp_order_col] = range(len(out))
    out[date_col] = _to_datetime_safe(out[date_col])

    merged = out.merge(f, on=[key, date_col], how="left")
    # Sort chronologically by (key, date_col) before ffill/bfill so unsorted
    # caller frames still inherit factors in true time order, then restore order.
    merged = merged.sort_values([key, date_col, tmp_order_col], kind="mergesort")
    # Fill strictly within each instrument group; chaining .bfill() directly on the
    # Series returned by groupby().ffill() would leak factors across instruments.
    merged[tmp_factor_col] = merged.groupby(key, dropna=False)[tmp_factor_col].ffill()
    merged[tmp_factor_col] = merged.groupby(key, dropna=False)[tmp_factor_col].bfill()
    merged = merged.sort_values(tmp_order_col, kind="mergesort").reset_index(drop=True)

    anchor_ts = pd.Timestamp(anchor)
    f_pos = f.loc[(f[tmp_factor_col] > 0) & np.isfinite(f[tmp_factor_col])].sort_values(date_col)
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
    ratio_arr = np.ones(len(merged), dtype=float)
    ratio_arr[valid] = factor_vals[valid] / anchor_vals[valid]
    ratio = pd.Series(ratio_arr, index=merged.index)

    for col in fields:
        if col in merged.columns:
            merged[col] = pd.to_numeric(merged[col], errors="coerce") * ratio
    merged = merged.drop(columns=[tmp_factor_col, tmp_order_col])
    merged[date_col] = original_dates
    return merged, anchor


__all__ = ["DEFAULT_FIELDS", "apply_adjustment", "factor_anchor"]
