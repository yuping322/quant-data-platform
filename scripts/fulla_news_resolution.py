"""Verify Sina publication identities without backdating edits or counting a repost twice."""

from __future__ import annotations

import hashlib
import re
from collections import defaultdict

import pandas as pd
import pyarrow.parquet as pq

from scripts.fulla_coverage import _quarantine, files_for


def _lookup(source, name, key, wanted):
    """Load only the bodies and IDs under examination, including prior publication days."""
    if not wanted:
        return []
    rows = []
    for path in files_for(source, name):
        if key not in pq.read_schema(path).names:
            continue
        frame = pd.read_parquet(path, filters=[(key, "in", list(wanted))])
        rows.extend(frame.to_dict("records"))
    return rows


def _single(rows, key):
    by_key = {}
    for row in rows:
        value = row[key]
        by_key[value] = None if value in by_key else row
    return by_key


def _digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def _text(value):
    return "" if pd.isna(value) else str(value).strip()


def _matches(row, body, stamp):
    headline = re.match(r"【([^】]+)】", body)
    return (
        _text(row.get("source")) == "sina"
        and _text(row.get("content")) == body
        and _text(row.get("title")) == (headline[1] if headline else "")
        and pd.Timestamp(row.get("pub_date")).date() == stamp.date()
    )


def _stamp(row):
    return pd.Timestamp(f"{pd.Timestamp(row['pub_date']).date()} {row['pub_time']}")


def _raw_matches(raw, body, stamp):
    return (
        raw is not None
        and _text(raw.get("source_id")) == "sina"
        and _text(raw.get("content")) == body
        and raw.get("content_hash") == _digest(body)
        and pd.Timestamp(raw.get("pub_ts")) == stamp
        and pd.Timestamp(raw.get("date")).date() == stamp.date()
        and pd.Timestamp(raw.get("first_seen_at")) >= stamp
    )


def _tagged(rows):
    tags = defaultdict(list)
    for row in rows:
        tags[row["source_id"]].append(row)
    return tags


def _signature(rows, body, stamp):
    if not all(_matches(row, body, stamp) for row in rows):
        return None
    return sorted((_text(row.get("symbol")), _text(row.get("url"))) for row in rows)


def _retain(source, result, name, mask, reason, seen):
    frame = result[name]
    if not mask.any():
        return
    evidence = frame.loc[mask].assign(observed_at=seen)
    report = dict(frame.attrs.get("news_evidence", {}))
    report[reason] = {
        "rows": len(evidence),
        "file": _quarantine(source, name, reason, evidence),
    }
    result[name] = frame.loc[~mask].copy()
    result[name].attrs["news_evidence"] = report


def reconcile_news(source, batch):
    """Retain the original version for scoring and the later observation in evidence.

    The Sina ID, original timestamp, source tags and both body hashes must agree
    across the separate tables. Unproven changes still reach the conflict gate.
    """
    if not {"news_raw", "news_flash", "stock_news"} <= set(batch):
        return batch
    raw = batch["news_raw"]
    flash = batch["news_flash"]
    if raw.empty or flash.empty or not {"first_seen_at", "content_hash"} <= set(raw):
        return batch
    if raw.first_seen_at.isna().any() or raw.first_seen_at.nunique() != 1:
        return batch
    seen = pd.Timestamp(raw.first_seen_at.iloc[0])
    events = _single(flash.to_dict("records"), "source_id")
    archived = _single(_lookup(source, "news_flash", "source_id", set(events)), "source_id")
    changed = {
        key
        for key, old in archived.items()
        if old
        and events[key]
        and re.fullmatch(r"sina:[0-9]+", key)
        and _text(old.get("content")) != _text(events[key].get("content"))
    }
    bodies = _single(raw.to_dict("records"), "content_hash")
    wanted = set(bodies) | {_digest(_text(archived[key].get("content"))) for key in changed}
    prior = _single(_lookup(source, "news_raw", "content_hash", wanted), "content_hash")
    fresh_tags = _tagged(batch["stock_news"].to_dict("records"))
    old_tags = _tagged(_lookup(source, "stock_news", "source_id", changed))
    edits = set()
    for key in changed:
        old, new = archived[key], events[key]
        before, after = _text(old.get("content")), _text(new.get("content"))
        stamp = _stamp(new)
        origin = prior.get(_digest(before))
        revision = bodies.get(_digest(after))
        if (
            before
            and after
            and stamp == _stamp(old)
            and _matches(old, before, stamp)
            and _matches(new, after, stamp)
            and _raw_matches(origin, before, stamp)
            and _raw_matches(revision, after, stamp)
            and _text(origin.get("url")) == _text(revision.get("url"))
            and pd.Timestamp(origin["first_seen_at"]) < seen
        ):
            old_keys = _signature(old_tags[key], before, stamp)
            if old_keys is not None and old_keys == _signature(fresh_tags[key], after, stamp):
                edits.add(key)

    result = dict(batch)
    if edits:
        for name in ("news_flash", "stock_news"):
            _retain(source, result, name, batch[name].source_id.isin(edits), "sina_edits", seen)
        # A newly seen body may also belong to a different, independent flash.
        remaining = {_digest(_text(v)) for v in result["news_flash"].content}
        edited = {_digest(_text(events[key]["content"])) for key in edits}
        _retain(source, result, "news_raw", raw.content_hash.isin(edited - remaining), "sina_edits", seen)

    # A body hash is not an article ID. Separate flashes with identical content
    # can have the same URL or no URL at all. Witness both publication times.
    days = {
        pd.Timestamp(old["date"]).date()
        for digest, old in prior.items()
        if old
        and bodies.get(digest)
        and pd.notna(old.get("date"))
        and old.get("pub_ts") != bodies[digest].get("pub_ts")
    }
    if not days:
        return result
    evidence = defaultdict(set)
    for record in [*_lookup(source, "news_flash", "pub_date", days), *events.values()]:
        if record and re.fullmatch(r"sina:[0-9]+", record["source_id"]):
            body = _text(record.get("content"))
            stamp = _stamp(record)
            if body and _matches(record, body, stamp):
                evidence[(_digest(body), stamp)].add(record["source_id"])
    reposts = set()
    for digest, new in bodies.items():
        old = prior.get(digest)
        if not old or not new:
            continue
        first, second = pd.Timestamp(old.get("pub_ts")), pd.Timestamp(new.get("pub_ts"))
        if first == second:
            continue
        body = _text(new.get("content"))
        original_ids = evidence[digest, first]
        later_ids = evidence[digest, second]
        if (
            body
            and first < second
            and _raw_matches(old, body, first)
            and _raw_matches(new, body, second)
            and original_ids
            and later_ids
            and original_ids.isdisjoint(later_ids)
        ):
            reposts.add(digest)
    _retain(source, result, "news_raw", result["news_raw"].content_hash.isin(reposts), "sina_reposts", seen)
    return result
