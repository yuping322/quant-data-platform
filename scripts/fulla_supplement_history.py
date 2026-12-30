"""Bounded history using the production feed adapters and immutable append gate."""

from datetime import timedelta

import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import read
from scripts.fulla_panels import _append
from scripts.fulla_supplement import Refresh, normalized

SUPPLEMENT_HISTORY = (
    "gold_price",
    "institutional_research",
    "etf_option_iv_surface",
    "index_weight",
    "index_components",
)


def _indices(refresh, codes):
    parts = []
    for code in codes:
        raw = refresh.pages("index_weight", index_code=code, **refresh.window)
        if raw.empty:
            continue
        if (
            not raw.index_code.eq(code).all()
            or raw.duplicated(["trade_date", "con_code"]).any()
            or raw.weight.isna().any()
            or raw.weight.lt(0).any()
            or not raw.groupby("trade_date").weight.sum().between(98, 102).all()
        ):
            raise ValueError("Incomplete or invalid dated weights")
        parts.append(normalized(raw, {"con_code": "symbol"}))
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def backfill_supplements(source, client, start, stop, observed, tables):
    """Never project current membership into past dates or invent an announcement."""
    names = set(SUPPLEMENT_HISTORY).intersection(tables)
    if not names:
        return []
    indices = names.intersection({"index_components", "index_weight"})
    codes = (
        sorted(read(source, "index_weight", ["index_code"]).index_code.dropna().unique()) if indices else []
    )
    if indices and not codes:
        raise ValueError("No published benchmark universe")
    chunks = {name: [] for name in sorted(names)}
    origins = {}
    missing_org_rows = 0
    review_files = []
    first = start
    while first <= stop:
        last = min(first + timedelta(days=30), stop)
        refresh = Refresh(source, last, observed, (last - first).days, client.call)
        indices_data = _indices(refresh, codes) if indices else None
        for name in chunks:
            if name in indices:
                data = indices_data
                origins[name] = "tushare.index_weight"
                if name == "index_components" and not data.empty:
                    data = data[["index_code", "symbol", "date"]]
            else:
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
        if name in indices and (frame.empty or set(frame.index_code) != set(codes)):
            raise ValueError("No dated observations for one or more requested benchmarks")
        result = _append(source, name, frame, origins.get(name, ""))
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
