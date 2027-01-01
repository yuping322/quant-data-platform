"""Read fund-share snapshots with the historical client's bounded, shared request clock."""

from __future__ import annotations

import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_prefetch import ordered_pages

# Quarter-end fund_share responses can exceed twelve full 1,000-row pages.
# Reserve capacity for the final short/empty page. Exhaustion is still fatal.
SHARE_PAGE_LIMIT = 1000
SHARE_MAX_PAGES = 60


def dated_shares(client, days):
    """Return only dated, non-overlapping pages, in the requested trading-day order."""
    requested = list(days)
    if len(set(requested)) != len(requested):
        raise ValueError("Duplicate requested share day")
    queries = ({"trade_date": day} for day in requested)
    replies = ordered_pages(client, "fund_share", queries, limit=SHARE_PAGE_LIMIT, max_pages=SHARE_MAX_PAGES)
    parts = []
    for day, raw in zip(requested, replies, strict=True):
        if raw.empty:
            continue
        if not {"trade_date", "ts_code", "fd_share"} <= set(raw):
            raise ValueError("Invalid fund_share response")
        dates = parse_date_series(raw.trade_date, errors="raise").dt.strftime("%Y%m%d")
        codes = raw.ts_code.astype("string").str.strip()
        if not dates.eq(day).fillna(False).all() or codes.fillna("").eq("").any() or codes.duplicated().any():
            raise ValueError(f"Ambiguous or off-date fund_share pages for {day}")
        if len(raw) >= 12 * SHARE_PAGE_LIMIT:
            listed = int(codes.str.endswith((".SH", ".SZ")).sum())
            print(f"fund_share {day}: rows={len(raw)} listed={listed} other={len(raw) - listed}", flush=True)
        parts.append(raw.assign(ts_code=codes))
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def split_historical_codes(source, rows, counts, reviews):
    """Keep legacy nonstandard identifiers out of SH/SZ, without guessing their mapping."""
    from scripts.fulla_coverage import _quarantine

    if rows.empty:
        return rows
    codes = rows.ts_code.astype("string").str.strip()
    unknown = ~codes.str.fullmatch(r"[0-9]{6}\.(?:SH|SZ|OF)", na=False)
    if not unknown.any():
        return rows
    held = rows.loc[unknown].copy()
    rejected = codes.loc[unknown]
    reasons = pd.Series("unrecognized_market", index=held.index)
    reasons.loc[rejected.str.endswith(".OF")] = "legacy_off_exchange"
    reasons.loc[rejected.str.endswith((".SH", ".SZ"))] = "invalid_exchange_identifier"
    for reason, n in reasons.value_counts().items():
        counts[reason] = counts.get(reason, 0) + int(n)
    reviews.append(_quarantine(source, "etf_share_flow", "share_identifiers", held.assign(_reason=reasons)))
    # Publication is limited to exchange codes of the contractual format.
    # An unidentified row may never supply coverage for an otherwise absent day.
    return rows.loc[~unknown].copy()


def exchange_shares(frame):
    """Check all fund codes before restricting the exchange view to SH/SZ."""
    if frame.empty:
        return frame, 0
    codes = frame.etf_code.astype("string").str.strip()
    if not codes.str.fullmatch(r"[0-9]{6}\.(?:SH|SZ|OF)", na=False).all():
        raise ValueError("Unrecognized fund_share market or code")
    keep = codes.str.endswith((".SH", ".SZ"))
    listed = frame.loc[keep].assign(etf_code=codes[keep])
    if listed.duplicated(["etf_code", "date"]).any():
        raise ValueError("Duplicate listed share identity")
    return listed, int((~keep).sum())
