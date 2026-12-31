"""Read fund-share snapshots with the historical client's bounded, shared request clock."""

from __future__ import annotations

import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_prefetch import ordered_pages


def dated_shares(client, days):
    """Return only dated, non-overlapping pages, in the requested trading-day order."""
    requested = list(days)
    if len(set(requested)) != len(requested):
        raise ValueError("Duplicate requested share day")
    queries = ({"trade_date": day} for day in requested)
    replies = ordered_pages(client, "fund_share", queries, limit=1000, max_pages=12)
    parts = []
    for day, raw in zip(requested, replies, strict=True):
        if raw.empty:
            continue
        if not {"trade_date", "ts_code", "fd_share"} <= set(raw):
            raise ValueError("Invalid fund_share response")
        dates = parse_date_series(raw.trade_date, errors="raise").dt.strftime("%Y%m%d")
        codes = raw.ts_code.astype("string").str.strip()
        if not dates.eq(day).fillna(False).all() or codes.fillna("").eq("").any() or codes.duplicated().any():
            raise ValueError("Ambiguous or off-date fund_share pages")
        parts.append(raw.assign(ts_code=codes))
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
