"""Shared rules for resolving financial statement revisions before publication."""

import pandas as pd


def resolve_revisions(frame, keys):
    """Only a single explicitly marked revision may supersede competing values."""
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
        pending.append(group)
    held = pd.concat(pending, ignore_index=True) if pending else frame.iloc[:0]
    return pd.concat(keep, ignore_index=True), held, resolved
