"""Bounded offset pagination shared by the SDK and HTTP data sources."""

from collections.abc import Callable

import pandas as pd


def collect_pages(fetch: Callable[[int, int], pd.DataFrame], limit: int = 1000) -> pd.DataFrame:
    parts: list[pd.DataFrame] = []
    seen: set[int] = set()
    for page in range(1000):
        frame = fetch(limit, page * limit)
        if frame.empty:
            break
        if len(frame) > limit:
            raise ValueError("Provider ignored page size")
        hashes = set(pd.util.hash_pandas_object(frame, index=False).tolist())
        if seen.intersection(hashes):
            raise ValueError("Repeated or overlapping provider page")
        seen.update(hashes)
        parts.append(frame)
        if len(frame) < limit:
            break
    else:
        raise ValueError("Provider page budget exhausted")
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
