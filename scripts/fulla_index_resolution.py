"""Validate every tracked benchmark against dated source observations."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import MONTHLY_MAX_AGE, _quarantine, read

USABLE = {"observed", "lagging", "archive_only"}


class BenchmarkError(ValueError):
    """Safe aggregate diagnostics for incomplete historical and routine runs."""

    def __init__(self, benchmarks):
        super().__init__("Incomplete or invalid dated weights")
        self.benchmarks = benchmarks
        self.missing = [code for code, item in benchmarks.items() if item["state"] not in USABLE]


def _due_month(refresh):
    """Require the last closed month, including confirmed month-end holidays."""
    month = pd.Period(refresh.end, "M")
    remaining = pd.date_range(refresh.end + timedelta(days=1), month.end_time.date())
    if len(remaining):
        calendar = refresh.calendar
        dates = parse_date_series(calendar.date)
        tail = calendar.loc[dates.isin(remaining)]
        if (
            len(tail) != len(remaining)
            or dates.loc[tail.index].nunique() != len(remaining)
            or not tail.is_trading_day.astype(str).str.lower().isin({"false", "0", "0.0"}).all()
        ):
            return month - 1
    return month


def _complete(data):
    return (
        not data.empty
        and not data.isna().any().any()
        and not data.symbol.eq("").any()
        and not data.duplicated(["date", "symbol"]).any()
        and not data.weight.lt(0).any()
        and data.groupby("date").weight.sum().between(98, 102).all()
    )


def membership_conflicts(old, incoming):
    """Compare complete index-day sets only where that index-day already exists."""
    if old.empty or incoming.empty:
        return {}, incoming.iloc[:0]
    group = ["index_code", "date"]
    keys = [*group, "symbol"]

    def normalize(frame):
        data = frame[keys].copy()
        data["date"] = parse_date_series(data.date, errors="raise")
        for col in ("symbol", "index_code"):
            data[col] = data[col].astype("string").str.strip()
        return data

    before, after = normalize(old), normalize(incoming)
    old_groups = pd.MultiIndex.from_frame(before[group])
    new_groups = pd.MultiIndex.from_frame(after[group])
    shared = old_groups.unique().intersection(new_groups.unique())
    if shared.empty:
        return {}, incoming.iloc[:0]
    left = before.loc[old_groups.isin(shared)]
    right = after.loc[new_groups.isin(shared)]
    a, b = pd.MultiIndex.from_frame(left), pd.MultiIndex.from_frame(right)
    removed = left.loc[~a.isin(b)]
    added = right.loc[~b.isin(a)]
    repeated = pd.concat([left.loc[a.duplicated(keep=False)], right.loc[b.duplicated(keep=False)]])
    issues = pd.concat([removed, added, repeated])
    if issues.empty:
        return {}, incoming.iloc[:0]
    affected = pd.MultiIndex.from_frame(issues[group]).unique()
    return {
        "sessions": len(affected),
        "archive_only_members": len(removed),
        "source_only_members": len(added),
        "duplicate_member_rows": len(repeated),
    }, incoming.loc[new_groups.isin(affected)]


def _fetch(refresh, code, start, stop):
    raw = refresh.pages(
        "index_weight",
        index_code=code,
        start_date=start.strftime("%Y%m%d"),
        end_date=stop.strftime("%Y%m%d"),
    )
    if raw.empty:
        return pd.DataFrame()
    data = raw[["index_code", "trade_date", "con_code", "weight"]].rename(
        columns={"trade_date": "date", "con_code": "symbol"}
    )
    data["date"] = parse_date_series(data.date, errors="raise")
    data["symbol"] = data.symbol.astype("string").str.strip()
    data["weight"] = pd.to_numeric(data.weight, errors="raise")
    if (
        not _complete(data)
        or not data.index_code.eq(code).all()
        or not data.date.dt.date.between(start, stop).all()
    ):
        raise ValueError("Incomplete or invalid dated weights")
    return data


def _months(data):
    return set(data.date.dt.to_period("M")) if not data.empty else set()


def _request(refresh, code, windows, required, routine):
    """Probe a missing closed month directly. Never relabel an older row."""
    parts = []
    rechecked = []
    for start, stop in windows:
        current = _fetch(refresh, code, start, stop)
        if not current.empty:
            parts.append(current)
        if routine:
            for month in sorted(required - _months(current)):
                first = month.start_time.date()
                last = min(stop, month.end_time.date())
                if (first, last) == (start, stop):
                    continue
                rechecked.append(str(month))
                retry = _fetch(refresh, code, first, last)
                if not retry.empty:
                    parts.append(retry)
    frame = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    return frame, rechecked


def index_observations(refresh, start, *, routine=False):
    """Return all exact source dates or fail the batch with per-index aggregates."""
    stop = refresh.end
    columns = ["index_code", "date", "symbol"]
    if routine:
        columns.append("weight")
    prior = read(refresh.source, "index_weight", columns)
    if prior.empty or prior.index_code.isna().any():
        raise ValueError("No published benchmark universe")
    prior["date"] = parse_date_series(prior.date, errors="raise")
    eligible = prior.loc[prior.date.le(pd.Timestamp(stop))]
    grouped_dates = eligible.groupby("index_code").date
    visible = grouped_dates.max()
    if routine:
        latest = eligible.loc[eligible.date.eq(grouped_dates.transform("max"))].copy()
        latest["symbol"] = latest.symbol.astype("string").str.strip()
        latest["weight"] = pd.to_numeric(latest.weight, errors="coerce")
        windows = [(start, stop)]
        required = {_due_month(refresh)}
    else:
        periods = pd.period_range(start, stop, freq="M")
        windows = [(max(start, p.start_time.date()), min(stop, p.end_time.date())) for p in periods]
        required = {p for p in periods if p.start_time.date() >= start and p.end_time.date() <= stop}
    # Check both tables before either can append a changed same-day universe.
    # An entirely new index-day is accepted without carrying any members forward.
    panels = {
        "index_weight": prior,
        "index_components": read(refresh.source, "index_components", ["index_code", "date", "symbol"]),
    }
    for name, panel in panels.items():
        if not panel.empty:
            dates = parse_date_series(panel.date, errors="raise")
            panels[name] = panel.loc[dates.between(pd.Timestamp(start), pd.Timestamp(stop))]
    benchmarks = {}
    frames = []
    for code in sorted(prior.index_code.unique()):
        archived = visible.get(code)
        item: dict[str, Any] = {
            "archive_last": str(archived.date()) if pd.notna(archived) else None,
            "required_months": sorted(str(p) for p in required),
        }
        benchmarks[str(code)] = item
        try:
            frame, rechecked = _request(refresh, code, windows, required, routine)
        except (ValueError, KeyError, TypeError):
            item["state"] = "invalid"
            continue
        except Exception:
            # Avoid SDK trace contents, query parameters and provider credentials.
            item["state"] = "unavailable"
            continue
        missing = sorted(str(p) for p in required - _months(frame))
        item.update(
            state="missing" if missing or frame.empty else "observed",
            rows=len(frame),
            sessions=int(frame.date.nunique()) if not frame.empty else 0,
            last_observation=str(frame.date.max().date()) if not frame.empty else None,
            missing_months=missing,
            rechecked_months=rechecked,
        )
        if routine and missing and pd.notna(archived):
            # Never move an observation to a new date. A delayed publication
            # can use the last complete cross-section within the monthly SLA.
            age = (stop - archived.date()).days
            item["archive_age_days"] = age
            if age > MONTHLY_MAX_AGE:
                item["state"] = "stale"
            elif not _complete(latest.loc[latest.index_code.eq(code)]):
                item["state"] = "invalid_archive"
            elif archived.to_period("M") in required:
                item["state"] = "archive_only"
            else:
                item["state"] = "lagging"
        if not frame.empty:
            for name, panel in panels.items():
                if panel.empty:
                    continue
                drift, held = membership_conflicts(panel.loc[panel.index_code.eq(code)], frame)
                if drift:
                    item["state"] = "membership_conflict"
                    item.setdefault("membership_differences", {})[name] = drift
                    if routine:
                        item["review_file"] = _quarantine(refresh.source, "index_weight", "membership", held)
            frames.append(frame)
    if any(item["state"] not in USABLE for item in benchmarks.values()):
        raise BenchmarkError(benchmarks)
    data = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    data.attrs["benchmarks"] = benchmarks
    return data
