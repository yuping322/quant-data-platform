"""Evidence checks for append-only FullA event and security directory replays."""

import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS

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


def complete_observations(name, data, keys, metrics):
    """Keep an actual complete row only if all its duplicates are projections."""
    if name not in {"repurchase", "analyst_report"} or not metrics:
        return data
    repeated = data.duplicated(keys, keep=False)
    if not repeated.any():
        return data
    data = data.reset_index(drop=True)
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
