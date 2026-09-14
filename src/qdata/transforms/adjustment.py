"""Deterministic query-time qfq/hfq adjustment."""
from __future__ import annotations

import pandas as pd


def apply_adjustment(prices: pd.DataFrame, factors: pd.DataFrame, mode: str, *, date_col: str = "date", instrument_col: str = "instrument_id", fields: tuple[str, ...] = ("open", "high", "low", "close", "pre_close")) -> tuple[pd.DataFrame, str | None]:
    if mode == "none" or prices.empty:
        return prices.copy(), None
    if mode not in {"qfq", "hfq"}:
        raise ValueError(f"unsupported adjustment mode: {mode}")
    left_key = instrument_col if instrument_col in prices.columns and instrument_col in factors.columns else "symbol"
    if left_key not in prices.columns or left_key not in factors.columns:
        return prices.copy(), None
    f = factors.copy()
    f[date_col] = pd.to_datetime(f[date_col], errors="coerce")
    p = prices.copy(); p[date_col] = pd.to_datetime(p[date_col], errors="coerce")
    factor_col = "adj_factor" if "adj_factor" in f.columns else "factor"
    if factor_col not in f.columns:
        return prices.copy(), None
    f = f[[left_key, date_col, factor_col]].drop_duplicates([left_key, date_col]).sort_values([left_key, date_col])
    merged = p.merge(f, on=[left_key, date_col], how="left")
    merged[factor_col] = merged.groupby(left_key)[factor_col].ffill().bfill()
    anchor = merged[date_col].max() if mode == "qfq" else merged[date_col].min()
    anchor_values = merged.loc[merged[date_col] == anchor].set_index(left_key)[factor_col].to_dict()
    ratios = merged.apply(lambda r: r[factor_col] / anchor_values.get(r[left_key], r[factor_col]) if pd.notna(r[factor_col]) else 1.0, axis=1)
    for col in fields:
        if col in merged.columns:
            merged[col] = merged[col] * ratios
    merged = merged.drop(columns=[factor_col])
    merged[date_col] = p[date_col].values
    return merged, str(anchor.date()) if pd.notna(anchor) else None


__all__ = ["apply_adjustment"]
