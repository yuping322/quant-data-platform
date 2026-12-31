"""Bounded, two-pass fund NAV history using the backfill client's shared request clock."""

from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import requests

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import append, files_for
from scripts.fulla_panels import _metadata
from scripts.fulla_prefetch import ordered_pages

NAV_TABLES = {"etf_nav_premium", "fund_nav"}


def verify_announcement(original, check, market, day, observed, references):
    """A priced record needs the identical NAV and all its original source fields."""
    row = check.iloc[0]
    if str(original.get("market", market)) != market:
        return "identity_mismatch", None
    value = pd.to_numeric(check.unit_nav, errors="coerce").iloc[0]
    if pd.isna(value) or not np.isfinite(value) or value <= 0 or float(value) != float(original.unit_nav):
        return "price_mismatch", None
    if "ann_date" not in check:
        return "unverified_announcement", None
    blank = pd.isna(row.ann_date) or not str(row.ann_date).strip()
    for field in set(original.index) | set(row.index):
        if field in {"ts_code", "nav_date", "ann_date", "market", "unit_nav"}:
            continue
        before, after = original.get(field), row.get(field)
        if pd.isna(before):
            if blank and pd.notna(after):
                return "field_mismatch", None
            continue
        if pd.isna(after):
            return "field_mismatch", None
        if field in references:
            if not np.isfinite(float(before)) or float(before) != float(after):
                return "field_mismatch", None
        elif str(before) != str(after):
            return "field_mismatch", None
    if blank:
        if "ann_date" not in original.index:
            return "unverified_announcement", None
        return "source_unannounced", row
    publication = parse_date_series(check.ann_date).iloc[0]
    if pd.isna(publication) or not day <= publication <= pd.Timestamp(observed):
        return "unverified_announcement", None
    return "recovered", (float(value), publication)


def _pages(client, queries):
    return ordered_pages(client, "fund_nav", queries, limit=1000, max_pages=60)


def dated_nav(client, days, market, missing):
    """Fully page each market-day, including days below the unpaged endpoint's apparent cap."""
    if len(set(days)) != len(days):
        raise ValueError("Duplicate NAV session")
    queries = ({"nav_date": day, "market": market} for day in days)
    frames = []
    for day, raw in zip(days, _pages(client, queries), strict=True):
        if raw.empty:
            missing.append(day)
            continue
        if not {"ts_code", "nav_date", "unit_nav"} <= set(raw):
            raise ValueError("Missing fund_nav required fields")
        codes = raw.ts_code.astype("string").str.strip()
        dates = parse_date_series(raw.nav_date, errors="raise")
        if (
            codes.fillna("").eq("").any()
            or not dates.eq(pd.Timestamp(day)).all()
            or ("market" in raw and not raw.market.eq(market).fillna(False).all())
        ):
            raise ValueError("Unexpected fund_nav market or session")
        if codes.duplicated().any():
            announcements = parse_date_series(raw.reindex(columns=["ann_date"]).ann_date)
            if pd.DataFrame({"code": codes, "announcement": announcements}).duplicated().any():
                raise ValueError("Overlapping fund_nav pages")
        frames.append(raw)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def recheck_ranges(client, market, keys):
    """Read one independent range per code. Match only the requested keys, never adjacent days."""
    groups = list(keys.groupby("code", sort=True))
    queries = (
        {
            "ts_code": code,
            "market": market,
            "start_date": group.day.min().strftime("%Y%m%d"),
            "end_date": group.day.max().strftime("%Y%m%d"),
        }
        for code, group in groups
    )

    def checked_pages(*args, **kwargs):
        try:
            return client.pages(*args, **kwargs)
        except (ValueError, TypeError, RuntimeError, requests.RequestException, TimeoutError):
            # Keep failure distinct from a successfully paginated empty reply.
            return None

    reader = SimpleNamespace(parallel_pages=client.parallel_pages, pages=checked_pages)
    for (code, group), raw in zip(groups, _pages(reader, queries), strict=True):
        failure = None
        if raw is None:
            failure = "request_failed"
        elif raw.empty:
            failure = "empty_response"
        elif not {"ts_code", "nav_date", "unit_nav"} <= set(raw):
            failure = "identity_mismatch"
        else:
            days = parse_date_series(raw.nav_date)
            if (
                not raw.ts_code.eq(code).fillna(False).all()
                or ("market" in raw and not raw.market.eq(market).fillna(False).all())
                or not days.between(group.day.min(), group.day.max()).fillna(False).all()
            ):
                failure = "identity_mismatch"
            elif days.duplicated().any():
                failure = "ambiguous_response"
        if failure:
            for i in group.index:
                yield i, failure, None
            continue
        positions = {day: j for j, day in enumerate(days)}
        for i, day in group.day.items():
            if day not in positions:
                yield i, "empty_response", None
            else:
                yield i, None, raw.iloc[[positions[day]]]


class NavStage:
    """Compare each month with immutable prior shards; expose no new shard until every gate passes."""

    def __init__(self, source, work, names):
        self.source = source
        self.work = Path(work)
        self.results = {}
        self.prior = set()
        for name in names:
            self.results[name] = {**_metadata(source, name), "status": "empty"}
            for path in files_for(source, name):
                rel = path.relative_to(source)
                self.prior.add(rel)
                target = self.work / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(path, target)

    def add(self, name, frame, origin):
        result = self.results[name]
        if result["status"] == "conflict":
            return
        audit = append(self.work, name, frame, origin)
        if audit["state"] != "ok":
            result.update(status=audit["state"], audit=audit)
            return
        result["added_rows"] += audit["added"]
        result["rows_after"] += audit["added"]
        result.update(status="ok", audit={**audit, "added": result["added_rows"]})

    def publish(self, results):
        blocked = [r["table"] for r in results if r["status"] != "ok"]
        if blocked:
            for result in results:
                if result["status"] == "ok":
                    result.update(status="blocked", blocked_by=blocked)
                result.update(complete=False, added_rows=0, rows_after=result["rows_before"])
                if "audit" in result:
                    result["audit"].update(state=result["status"], added=0)
            return
        pending = [
            (path, self.source / rel)
            for name in self.results
            for path in files_for(self.work, name)
            if (rel := path.relative_to(self.work)) not in self.prior
        ]
        linked = []
        try:
            for path, target in pending:
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(path, target)
                linked.append((path, target))
        except OSError:
            for path, target in linked:
                if target.exists() and path.samefile(target):
                    target.unlink()
            raise
