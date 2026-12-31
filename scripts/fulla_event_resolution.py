"""Evidence checks for append-only FullA event and security directory replays."""

import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series

_PLEDGE_ORDER = (
    "pledgee",
    "start_date",
    "end_date",
    "is_release",
    "release_date",
    "pledge_shares",
    "is_buyback",
)
RANK_FIELDS = {
    "shareholder_changes": ("after_shares", "change_shares", "avg_price"),
    "equity_pledge": _PLEDGE_ORDER,
    "stock_pledge_detail": _PLEDGE_ORDER,
}
PROJECTION_TABLES = {*RANK_FIELDS, "analyst_report", "repurchase"}

# Require the original group and non-trivial measurements. A missing period,
# seat reason or trade direction can never suffice on its own.
REPLAY_GROUPS = {
    "repurchase": {"symbol", "announce_date", "status"},
    "dragon_tiger_detail": {"symbol", "date", "broker"},
    "shareholder_changes": {"symbol", "announce_date", "shareholder"},
}


def qualified_listings(old, data):
    """Compare a legacy six-digit listing only with a unique qualified code."""
    bare = old.symbol.astype("string").str.fullmatch(r"\d{6}", na=False)
    if not bare.any():
        return old
    codes = data.symbol.astype("string").drop_duplicates()
    codes = codes[codes.str.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", na=False)]
    stems = codes.str[:6]
    legacy = old.loc[bare, "symbol"].astype("string")
    if legacy.isin(stems[stems.duplicated(keep=False)]).any():
        raise ValueError("ambiguous historical listing code")
    aliases = dict(zip(stems, codes, strict=True))
    original = old.symbol.astype("string")
    return old.assign(symbol=original.map(aliases).astype("string").fillna(original))


def _event_anchors(name, rows):
    """Require measurements beyond a synthetic rank in every reported copy."""
    if name == "shareholder_changes":
        if not {"after_shares", "change_shares", "direction"} <= set(rows):
            return pd.Series(False, index=rows.index)
        after = pd.to_numeric(rows.after_shares, errors="coerce")
        change = pd.to_numeric(rows.change_shares, errors="coerce")
        increase = rows.direction.eq("IN") & change.gt(0) & after.ge(change)
        decrease = rows.direction.eq("DE") & change.lt(0) & after.ge(0)
        return (increase | decrease).fillna(False)
    if not {"pledgee", "start_date", "pledge_shares"} <= set(rows):
        return pd.Series(False, index=rows.index)
    shares = pd.to_numeric(rows.pledge_shares, errors="coerce")
    start = parse_date_series(rows.start_date)
    anchors = rows.pledgee.astype("string").str.strip().ne("") & start.notna() & shares.gt(0)
    for col in ("end_date", "release_date"):
        if col in rows:
            anchors &= rows[col].isna() | parse_date_series(rows[col]).ge(start)
    return anchors.fillna(False)


def _ranked_projections(name, data, keys, metrics, repeated):
    """Compare all tied rows together. Never assign a rank from a disputed ratio."""
    rows = data.loc[repeated]
    groups = rows.groupby(keys, dropna=False, sort=False).ngroup()
    fields = rows[metrics]
    # Missing dimensions of the event itself cannot establish identity.
    dimensions = [c for c in (*RANK_FIELDS[name], "_source") if c in rows]
    anchors = _event_anchors(name, rows) & rows[keys].notna().all(axis=1)
    anchors &= ~fields.isin([np.inf, -np.inf]).any(axis=1)
    valid = anchors.groupby(groups).all()
    if dimensions:
        valid &= rows[dimensions].groupby(groups).nunique(dropna=False).eq(1).all(axis=1)
    counts = fields.groupby(groups).nunique(dropna=True)
    valid &= counts.le(1).all(axis=1)
    # One *actual* row must contain the entire union of observations. This
    # rules out complementary fragments and does not depend on source order.
    complete = fields.notna().sum(axis=1).eq(groups.map(counts.gt(0).sum(axis=1)))
    valid &= complete.groupby(groups).sum().eq(1)
    return data.drop(index=rows.index[groups.map(valid) & ~complete])


def complete_observations(name, data, keys, metrics):
    """Keep an actual complete row only if all its duplicates are projections."""
    if name not in PROJECTION_TABLES or not metrics:
        return data
    repeated = data.duplicated(keys, keep=False)
    if not repeated.any():
        return data
    data = data.reset_index(drop=True)
    if name in RANK_FIELDS:
        return _ranked_projections(name, data, keys, metrics, repeated.to_numpy())
    skip = []
    for _, rows in data.loc[repeated.to_numpy()].groupby(keys, dropna=False, sort=False):
        observations = rows[metrics]
        if observations.nunique(dropna=True).gt(1).any():
            continue
        if name == "repurchase":
            anchors = observations.reindex(columns=["repurchase_shares", "repurchase_amount"])
            if not anchors.gt(0).all(axis=0).any():
                continue
        full = observations.notna().sum(axis=1).eq(observations.notna().any().sum())
        if full.sum() == 1:
            skip.extend(rows.index[~full])
    return data.drop(index=skip)


def legacy_alignment_inputs(old, fresh, keys):
    """Only a complete, undisputed group may establish an old rank or direction."""
    if old.empty:
        return old, fresh
    missing = {
        key: pd.Series(pd.NA, index=old.index, dtype=dtype)
        for key, dtype in (("rank", "Int64"), ("direction", "string"))
        if key in keys and key not in old
    }
    if missing:
        old = old.assign(**missing)
    if fresh.empty or not old[keys].isna().any().any():
        return old, fresh
    disputed = fresh[keys].isna().any(axis=1) | fresh.duplicated(keys, keep=False)
    if not disputed.any():
        return old, fresh
    group = [k for k in keys if k not in {"direction", "rank"}]
    blocked = pd.MultiIndex.from_frame(fresh.loc[disputed, group])
    eligible = ~pd.MultiIndex.from_frame(fresh[group]).isin(blocked)
    return old, fresh.loc[eligible]


def replay_metrics(name):
    contract = DEFAULT_CONTRACTS.get(name)
    return [c for c in contract.field_names if c not in (*contract.storage_key, "_source")]


def verified_replays(name, data, old, current_keys, old_keys):
    """Prove singleton replays. Never infer an identity by order or partial amount alone."""
    if name not in REPLAY_GROUPS or not REPLAY_GROUPS[name].issubset(current_keys.names):
        return set()
    # Repeated groups in either direction require additional evidence.
    unique = ~current_keys.duplicated(keep=False) & current_keys.isin(
        old_keys[~old_keys.duplicated(keep=False)]
    )
    positions = np.flatnonzero(unique)
    if not len(positions):
        return set()
    left = data.iloc[positions].reset_index(drop=True)
    right = old.set_index(old_keys)
    right = right[~right.index.duplicated(keep=False)].reindex(current_keys[unique]).reset_index(drop=True)
    same = pd.Series(True, index=left.index)
    if "rank" in right:
        same &= right["rank"].isna() | right["rank"].eq(left["rank"]).fillna(False)
    metrics = replay_metrics(name)
    x, y = left.reindex(columns=metrics), right.reindex(columns=metrics)
    for col in metrics:
        same &= (x[col].isna() & y[col].isna()) | x[col].eq(y[col]).fillna(False)
    same &= ~x.isin([np.inf, -np.inf]).any(axis=1)
    if name == "repurchase":
        same &= x.repurchase_shares.gt(0) & x.repurchase_amount.gt(0)
    elif name == "dragon_tiger_detail":
        same &= x.notna().sum(axis=1).ge(2) & x.fillna(0).ne(0).any(axis=1)
    elif name == "shareholder_changes":
        same &= x.change_shares.abs().gt(0) & x.after_shares.notna()
    return set(positions[same.fillna(False).to_numpy(dtype=bool)])
