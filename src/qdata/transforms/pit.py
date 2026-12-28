"""Point-in-time selection helpers."""
from __future__ import annotations

import pandas as pd


def _parse_pit_series(series: pd.Series) -> pd.Series:
    raw = series
    if pd.api.types.is_integer_dtype(raw) or pd.api.types.is_float_dtype(raw):
        non_na = raw.dropna()
        if (
            not non_na.empty
            and (non_na % 1 == 0).all()
            and ((non_na >= 19000101) & (non_na <= 21991231)).all()
        ):
            str_ser = raw.map(lambda v: f"{int(v)}" if pd.notna(v) else None).astype("string")
            return pd.to_datetime(str_ser, format="%Y%m%d", errors="coerce")
    return pd.to_datetime(raw, errors="coerce")


def _parse_knowledge_time(knowledge_time: object) -> pd.Timestamp:
    if (
        isinstance(knowledge_time, int)
        and not isinstance(knowledge_time, bool)
        and 19000101 <= knowledge_time <= 21991231
    ):
        return pd.to_datetime(str(knowledge_time), format="%Y%m%d")
    kt = pd.Timestamp(knowledge_time)  # type: ignore[arg-type]
    if pd.isna(kt):
        raise ValueError(f"invalid knowledge_time: {knowledge_time!r}")
    return kt


def _normalize_pit_timestamps(
    series: pd.Series, knowledge_time
) -> tuple[pd.Series, pd.Timestamp]:
    """Align tz-naive / tz-aware timestamps for safe point-in-time comparison."""
    avail = _parse_pit_series(series)
    kt = _parse_knowledge_time(knowledge_time)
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
