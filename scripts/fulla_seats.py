"""Reconcile legacy Dragon and Tiger seats against complete per-session pages."""

import numpy as np
import pandas as pd

from scripts.fulla_coverage import _quarantine, event_identity, read
from scripts.fulla_gaps import calendar
from scripts.fulla_prefetch import ordered_pages

NAME = "dragon_tiger_detail"
GROUP = ["date", "symbol", "broker"]
DETAIL = ["type", "reason", "rank"]
MONEY = ["buy_amount", "sell_amount", "net_amount"]


def _forced_pairs(hits):
    """Find forced assignments without choosing between valid alternatives.

    An old seat with only one possible new row must consume it. After removing
    these assignments, a nonempty remainder with no forced old row has either
    no cover or an alternative cover along a cycle or a path to an unused row.
    The caller blocks the whole group if even one old row remains unmatched.
    """
    result = []
    while not hits.empty:
        forced = hits.loc[~hits._old.duplicated(keep=False)]
        forced = forced.loc[~forced._new.duplicated(keep=False)]
        if forced.empty:
            break
        result.append(forced)
        hits = hits.loc[~hits._new.isin(forced._new)]
    return pd.concat(result, ignore_index=True) if result else hits.iloc[:0]


def reconcile(old, fresh):
    """Return a one-to-one reconciliation. Never turn a rank shift into a second trade."""
    keys = GROUP + DETAIL
    old = old.reset_index(drop=True).copy()
    fresh = fresh.drop_duplicates().reset_index(drop=True)
    if old.empty:
        old = fresh.iloc[:0].copy()
    elif old[GROUP].isna().any().any():
        raise ValueError("Incomplete legacy seat group")
    for col in [*DETAIL, *MONEY]:
        if col not in old:
            old[col] = pd.Series(index=old.index, dtype=fresh[col].dtype)
    if old.empty:
        matched = pd.DataFrame(columns=["_old", "_new"])
    else:
        pairs = old.assign(_old=old.index).merge(
            fresh.assign(_new=fresh.index), on=GROUP, suffixes=("", "_new")
        )
        # Require at least one nonzero side and the net or opposite side.
        amounts = pairs[MONEY]
        same = amounts.notna().sum(axis=1).ge(2) & amounts.fillna(0).ne(0).any(axis=1)
        same &= ~amounts.isin([np.inf, -np.inf]).any(axis=1)
        for col in DETAIL + MONEY:
            same &= pairs[col].isna() | pairs[col].eq(pairs[col + "_new"]).fillna(False)
        hits = pairs.loc[same, ["_old", "_new"]]
        matched = _forced_pairs(hits)

    # If any old row lacks a unique match, hold the entire seat for that day.
    # This includes seats with multiple plausible reasons or changed amounts.
    unresolved = old.loc[~old.index.isin(matched._old), GROUP]
    blocked = pd.MultiIndex.from_frame(fresh[GROUP]).isin(pd.MultiIndex.from_frame(unresolved))
    blocked |= (
        fresh.duplicated(keys, keep=False)
        | fresh[keys].isna().any(axis=1)
        | fresh[MONEY].isna().all(axis=1)
        | fresh[MONEY].isin([np.inf, -np.inf]).any(axis=1)
    ).to_numpy()
    if blocked.any():
        blocked = pd.MultiIndex.from_frame(fresh[GROUP]).isin(
            pd.MultiIndex.from_frame(fresh.loc[blocked, GROUP])
        )
    matched = matched.loc[~matched._new.isin(fresh.index[blocked])]
    recovered = 0
    if not matched.empty:
        recovered = int(old.loc[matched._old, DETAIL].isna().any(axis=1).sum())
        for col in DETAIL:
            old.loc[matched._old, col] = fresh.loc[matched._new, col].to_numpy()
    additions = fresh.loc[~blocked & ~fresh.index.isin(matched._new)]
    result = pd.concat([old, additions], ignore_index=True) if not old.empty else additions.copy()
    if result.dropna(subset=keys).duplicated(keys).any():
        raise ValueError("Duplicate verified seat identity")
    return result, recovered, fresh.loc[blocked]


def backfill_seats(source, client, start, stop):
    from scripts.fulla_backfill import _cast_to_schema, _legacy_events, _table_schema, _write_by_year

    days = calendar(source, start, stop)
    schema = _table_schema(NAME)
    old = _legacy_events(read(source, NAME), schema)
    requests = ({"trade_date": day.replace("-", "")} for day in days)
    frames = []
    missing = []
    for day, raw in zip(days, ordered_pages(client, "top_inst", requests, limit=1000), strict=True):
        if raw.empty:
            missing.append(day)
            continue
        frame = _cast_to_schema(
            raw.rename(
                columns={
                    "ts_code": "symbol",
                    "trade_date": "date",
                    "exalter": "broker",
                    "side": "type",
                    "buy": "buy_amount",
                    "sell": "sell_amount",
                    "net_buy": "net_amount",
                }
            ),
            schema,
        )
        if (
            not set(GROUP + MONEY + ["reason", "type"]) <= set(frame)
            or not frame.date.eq(pd.Timestamp(day).date()).all()
        ):
            raise ValueError("Incomplete or out-of-window seat response")
        frames.append(frame.assign(_source="top_inst"))
    if not frames or missing:
        raise ValueError(f"Missing top_inst sessions: {len(missing)}")
    fresh = event_identity(NAME, pd.concat(frames, ignore_index=True))
    combined, recovered, held = reconcile(old, fresh)
    info = {}
    if not held.empty:
        info["review_file"] = _quarantine(source, NAME, "legacy_seats", held)
    replaced, folder = _write_by_year(source, NAME, combined, "date", schema)
    return {
        "table": NAME,
        "table_path": folder,
        "status": "ok",
        "replaced_files": replaced,
        "sessions": len(days),
        "rows_before": len(old),
        "rows_after": len(combined),
        "added_rows": len(combined) - len(old),
        "restored_identities": recovered,
        "conflicting_rows_held": len(held),
        **info,
    }
