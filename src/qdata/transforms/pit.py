"""Point-in-time selection helpers."""
from __future__ import annotations

import pandas as pd


def _normalize_pit_timestamps(
    series: pd.Series, knowledge_time
) -> tuple[pd.Series, pd.Timestamp]:
    """Align tz-naive / tz-aware timestamps for safe point-in-time comparison."""
    avail = pd.to_datetime(series, errors="coerce")
    kt = pd.Timestamp(knowledge_time)
    avail_tz = getattr(avail.dt, "tz", None)
    if avail_tz is not None and kt.tzinfo is not None:
        avail = avail.dt.tz_convert("UTC")
        kt = kt.tz_convert("UTC")
    elif avail_tz is None and kt.tzinfo is not None:
        # Naive disclosure dates (e.g. "2026-08-20") have no timezone metadata;
        # strip tz from knowledge_time to compare wall-clock timestamps without DST errors.
        kt = kt.tz_localize(None)
    elif avail_tz is not None and kt.tzinfo is None:
        avail = avail.dt.tz_localize(None)
    return avail, kt


def as_of(
    frame: pd.DataFrame,
    knowledge_time,
    *,
    available_at: str = "available_at",
    business_key: list[str] | tuple[str, ...] = (),
) -> pd.DataFrame:
    if available_at not in frame.columns:
        return frame.copy()
    avail, kt = _normalize_pit_timestamps(frame[available_at], knowledge_time)
    known = avail <= kt
    out = frame.loc[known].copy()
    if business_key and not out.empty:
        sort_col = "__pit_avail_ts__"
        out[sort_col] = avail.loc[known].values
        sort_cols = [*business_key, sort_col]
        out = (
            out.sort_values(sort_cols, kind="mergesort")
            .drop_duplicates(list(business_key), keep="last")
            .drop(columns=[sort_col])
        )
    return out.reset_index(drop=True)


__all__ = ["as_of"]
