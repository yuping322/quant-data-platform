"""Bounded history using the production feed adapters and immutable append gate."""

from datetime import timedelta

import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_index_resolution import index_observations
from scripts.fulla_panels import _append
from scripts.fulla_supplement import Refresh

SUPPLEMENT_HISTORY = (
    "gold_price",
    "institutional_research",
    "etf_option_iv_surface",
    "index_weight",
    "index_components",
)


def backfill_supplements(source, client, start, stop, observed, tables):
    """Never project current membership into past dates or invent an announcement."""
    names = set(SUPPLEMENT_HISTORY).intersection(tables)
    if not names:
        return []
    indices = names.intersection({"index_components", "index_weight"})
    chunks = {name: [] for name in sorted(names)}
    origins = {}
    if indices:
        refresh = Refresh(source, stop, observed, (stop - start).days, client.call)
        weights = index_observations(refresh, start)
        for name in indices:
            frame = weights if name == "index_weight" else weights[["index_code", "symbol", "date"]]
            chunks[name].append(frame)
            origins[name] = "tushare.index_weight"
    missing_org_rows = 0
    review_files = []
    first = start
    while first <= stop and names - indices:
        last = min(first + timedelta(days=30), stop)
        refresh = Refresh(source, last, observed, (last - first).days, client.call)
        for name in sorted(names - indices):
            data, origins[name] = refresh.inputs(name)
            if name == "institutional_research" and (count := data.attrs.get("missing_org_rows", 0)):
                missing_org_rows += count
                review_files.append(data.attrs["missing_org_file"])
            if data.empty:
                continue
            key = "survey_date" if name == "institutional_research" else "date"
            dates = parse_date_series(data[key], errors="raise").dt.date
            if name == "institutional_research":
                # Publication and survey dates may straddle adjacent windows.
                data = data.loc[dates.between(start, stop)]
            elif not dates.between(first, last).all():
                raise ValueError(f"{name}: ignored date window")
            if not data.empty:
                chunks[name].append(data)
        first = last + timedelta(days=1)
    results = []
    for name, parts in chunks.items():
        frame = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        result = _append(source, name, frame, origins.get(name, ""))
        if name in indices:
            result["benchmarks"] = weights.attrs["benchmarks"]
        if name == "institutional_research" and missing_org_rows:
            # Only identified visits belong to this table. Never manufacture
            # an organization from a visitor's name or claim unknowns were filled.
            result.update(
                missing_org_rows=missing_org_rows, review_files=review_files, scope="identified_organizations"
            )
        if not frame.empty:
            field = "survey_date" if name == "institutional_research" else "date"
            days = parse_date_series(frame[field], errors="raise")
            result.update(
                first_observation=str(days.min().date()),
                last_observation=str(days.max().date()),
                observed_sessions=int(days.nunique()),
            )
        results.append(result)
    return results
