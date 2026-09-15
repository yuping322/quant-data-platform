"""Point-in-time selection helpers."""
from __future__ import annotations

import pandas as pd


def as_of(
    frame: pd.DataFrame,
    knowledge_time,
    *,
    available_at: str = "available_at",
    business_key: list[str] | tuple[str, ...] = (),
) -> pd.DataFrame:
    if available_at not in frame.columns:
        return frame.copy()
    known = pd.to_datetime(frame[available_at], errors="coerce") <= pd.Timestamp(knowledge_time)
    out = frame.loc[known].copy()
    if business_key and not out.empty:
        sort_cols = [*business_key, available_at]
        out = out.sort_values(sort_cols, kind="mergesort").drop_duplicates(list(business_key), keep="last")
    return out.reset_index(drop=True)


__all__ = ["as_of"]
