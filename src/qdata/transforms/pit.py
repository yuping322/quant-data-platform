"""Point-in-time selection helpers."""
from __future__ import annotations

import math
from collections.abc import Sequence

import numpy as np
import pandas as pd

from qdata.time_utils import SHANGHAI_TZ, _is_int_yyyymmdd, parse_datetime_series


def _to_utc_timestamp(ts: pd.Timestamp) -> pd.Timestamp:
    """Convert a Timestamp to UTC, treating tz-naive values as Asia/Shanghai."""
    if pd.isna(ts):
        return pd.NaT  # type: ignore[return-value]
    if ts.tzinfo is None:
        return ts.tz_localize(SHANGHAI_TZ, ambiguous="NaT", nonexistent="shift_forward").tz_convert("UTC")
    return ts.tz_convert("UTC")


def _parse_pit_series(series: pd.Series) -> pd.Series:
    """Parse a date/timestamp Series safely into datetime64, never treating numbers as epoch ns.

    Handles integer/float YYYYMMDD, mixed object columns, heterogeneous string
    formats, and mixed tz-naive / tz-aware timestamps.
    """
    if series.empty:
        return pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    parsed = parse_datetime_series(series, errors="coerce")
    # If mixed tz-aware and tz-naive values yielded an object dtype Series of Timestamps,
    # normalize element-wise to UTC (naive interpreted as Asia/Shanghai).
    if parsed.dtype == object:
        converted = []
        for v in parsed:
            if pd.isna(v):
                converted.append(pd.NaT)
            else:
                try:
                    converted.append(_to_utc_timestamp(pd.Timestamp(v)))
                except (ValueError, TypeError, OverflowError):
                    converted.append(pd.NaT)
        return pd.Series(pd.DatetimeIndex(converted, tz="UTC"), index=series.index)
    return parsed


def _parse_knowledge_time(knowledge_time: object) -> pd.Timestamp:
    if isinstance(knowledge_time, bool) or knowledge_time is None:
        raise ValueError(f"invalid knowledge_time: {knowledge_time!r}")
    if isinstance(knowledge_time, (int, np.integer, float, np.floating)):
        if isinstance(knowledge_time, (float, np.floating)) and not math.isfinite(float(knowledge_time)):
            raise ValueError(f"invalid knowledge_time: {knowledge_time!r}")
        if _is_int_yyyymmdd(knowledge_time):
            iv = int(float(knowledge_time))
            kt = pd.to_datetime(f"{iv:08d}", format="%Y%m%d", errors="coerce")
            if pd.isna(kt):
                raise ValueError(f"invalid knowledge_time: {knowledge_time!r}")
            return kt
        raise ValueError(f"invalid knowledge_time: {knowledge_time!r}")
    try:
        kt = pd.Timestamp(knowledge_time)  # type: ignore[arg-type]
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError(f"invalid knowledge_time: {knowledge_time!r}") from exc
    if pd.isna(kt):
        raise ValueError(f"invalid knowledge_time: {knowledge_time!r}")
    return kt


def _normalize_pit_timestamps(
    series: pd.Series, knowledge_time: object
) -> tuple[pd.Series, pd.Timestamp]:
    """Align tz-naive (Asia/Shanghai) and tz-aware timestamps in UTC for exact PIT comparison."""
    avail = _parse_pit_series(series)
    kt = _parse_knowledge_time(knowledge_time)
    avail_tz = getattr(avail.dt, "tz", None)
    if avail_tz is None:
        avail_utc = avail.dt.tz_localize(
            SHANGHAI_TZ, ambiguous="NaT", nonexistent="shift_forward"
        ).dt.tz_convert("UTC")
    else:
        avail_utc = avail.dt.tz_convert("UTC")
    kt_utc = _to_utc_timestamp(kt)
    return avail_utc, kt_utc


def as_of(
    frame: pd.DataFrame,
    knowledge_time: object,
    *,
    available_at: str = "available_at",
    business_key: Sequence[str] = (),
    tie_breakers: Sequence[str] = (),
) -> pd.DataFrame:
    if available_at not in frame.columns:
        return frame.copy()
    avail, kt = _normalize_pit_timestamps(frame[available_at], knowledge_time)
    known = (avail <= kt).fillna(False)
    out = frame.loc[known].copy()
    if business_key and not out.empty:
        sort_col = "__pit_avail_ts__"
        out[sort_col] = avail.loc[known].to_numpy()
        temp_cols = [sort_col]
        extra_sort_cols: list[str] = []
        for idx, col in enumerate(tie_breakers):
            if col in out.columns and col != available_at and col not in business_key:
                # Try datetime parsing for timestamp-like tie breakers; otherwise sort natively.
                if col.endswith(("_at", "_date", "_time")) or col in {"f_ann_date", "ann_date", "pub_date"}:
                    tcol = f"__pit_tb_{idx}__"
                    tb_ts = _parse_pit_series(out[col])
                    if getattr(tb_ts.dt, "tz", None) is None:
                        tb_ts = tb_ts.dt.tz_localize(
                            SHANGHAI_TZ, ambiguous="NaT", nonexistent="shift_forward"
                        ).dt.tz_convert("UTC")
                    else:
                        tb_ts = tb_ts.dt.tz_convert("UTC")
                    out[tcol] = tb_ts.to_numpy()
                    extra_sort_cols.append(tcol)
                    temp_cols.append(tcol)
                else:
                    extra_sort_cols.append(col)
        sort_cols = [*business_key, sort_col, *extra_sort_cols]
        out = (
            out.sort_values(sort_cols, kind="mergesort", na_position="first")
            .drop_duplicates(list(business_key), keep="last")
            .drop(columns=temp_cols)
        )
    return out.reset_index(drop=True)


__all__ = ["as_of"]
