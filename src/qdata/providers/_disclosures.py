"""Shared rules for resolving financial statement revisions before publication."""

import pandas as pd


def resolve_revisions(frame, keys):
    """Only a single explicitly marked revision may supersede competing values.

    An exact subset of a row with the same identity and update flag adds no
    information. Never splice incomplete records or pick by input order.
    """
    flag = "_revision_flag"
    payload = [c for c in frame if c != flag]
    frame = frame.drop_duplicates().reset_index(drop=True)
    duplicates = frame.duplicated(keys, keep=False)
    keep = [frame.loc[~duplicates, payload]]
    pending = []
    resolved = 0
    for _, group in frame.loc[duplicates].groupby(keys, dropna=False):
        values = group[payload].drop_duplicates()
        if len(values) == 1:
            keep.append(values)
            continue
        if flag in group:
            flags = pd.to_numeric(group[flag], errors="coerce")
            marked = group.loc[flags.eq(1), payload].drop_duplicates()
            if flags.isin([0, 1]).all() and len(marked) == 1:
                keep.append(marked)
                resolved += 1
                continue
            if (
                flags.isin([0, 1]).all()
                and flags.nunique() == 1
                and not values[keys].isna().any().any()
                and values.nunique(dropna=True).le(1).all()
            ):
                observed = values.notna()
                complete = observed.eq(observed.any(axis=0), axis="columns").all(axis=1)
                if complete.sum() == 1:
                    keep.append(values.loc[complete])
                    resolved += 1
                    continue
        pending.append(group)
    held = pd.concat(pending, ignore_index=True) if pending else frame.iloc[:0]
    return pd.concat(keep, ignore_index=True), held, resolved
