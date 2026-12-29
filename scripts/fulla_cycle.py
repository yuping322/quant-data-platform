"""Gate the 15 FullA session feeds and the weekly disclosure refresh before publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import ProviderRequest, TushareProvider
from qdata.quality.rules import check_frame_value_sanity, check_primary_key_duplicates
from qdata.storage._io import write_text_atomic
from qdata.storage._parquet import write_atomic_parquet
from scripts import fulla_coverage, fulla_sessions, fulla_snapshot, fulla_supplement
from scripts.fulla_status import classify
from scripts.routine_update import WEEKLY_EXTRA_DATASETS, refresh_manifest


def validate_addition(name: str, frame: pd.DataFrame) -> None:
    contract = DEFAULT_CONTRACTS.get(name)
    keys = tuple(contract.storage_key)
    if not set(keys) <= set(frame.columns) or frame.empty:
        raise ValueError(f"{name}: empty or missing keys")
    issues = check_primary_key_duplicates(name, frame, keys) + check_frame_value_sanity(name, frame)
    errors = [i.code for i in issues if i.severity == "critical"]
    if errors:
        raise ValueError(f"{name}: {errors}")


def new_disclosures(name: str, folder: Path, data: pd.DataFrame) -> pd.DataFrame:
    """Date cohorts are fetched by public announcement, grouped by actual report year."""
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    if data[keys].isna().any().any():
        raise ValueError(f"{name}: incomplete disclosure key")
    incoming = data.drop_duplicates().copy()

    def normalized_keys(frame: pd.DataFrame) -> pd.MultiIndex:
        key = frame[keys].copy()
        for col in keys:
            if col.endswith("_date"):
                key[col] = pd.to_datetime(key[col], errors="raise").dt.strftime("%Y-%m-%d")
            else:
                key[col] = key[col].astype(str).str.replace(r"\.0$", "", regex=True)
        return pd.MultiIndex.from_frame(key)

    existing = [pd.read_parquet(f, columns=keys) for f in folder.glob("*.parquet")]
    if not existing:
        raise ValueError(f"Missing history {name}")
    taken = normalized_keys(pd.concat(existing, ignore_index=True))
    return incoming.loc[~normalized_keys(incoming).isin(taken)]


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


def weekly(root: Path, through: date, days: int, provider: Any, *, backlog=None) -> dict[str, Any]:
    report: dict[str, Any] = {}
    for name in WEEKLY_EXTRA_DATASETS:
        frames = []
        review = root.parent / "disclosure_review" / name
        retry_days = {date.fromisoformat(d) for d in (backlog or {}).get(name, [])}
        failed = []
        folder = root / "quarterly" / name
        for file in review.glob("*.parquet"):
            unresolved = new_disclosures(name, folder, pd.read_parquet(file))
            retry_days.update(date.fromisoformat(str(x)[:10]) for x in unresolved.pub_date)
        lookback = {through - timedelta(days=i) for i in range(days)}
        dates = sorted(lookback | retry_days, reverse=True)
        for index, day in enumerate(dates):
            response = provider.fetch(
                ProviderRequest(dataset=name, start=day, end=day, parameters={"include_revision_flag": True})
            )
            if response.error or response.data is None or len(response.data) >= 5000:
                failed.append(day.isoformat())
                print(f"::warning::{name} unavailable or possibly truncated on {day}")
                if len(failed) >= 3:
                    failed.extend(str(d) for d in dates[index + 1 :])
                    break
                continue
            if not response.data.empty:
                frames.append(response.data)
        report[name] = {"appended": 0}
        if failed:
            report[name].update(warning="Disclosure dates pending", retry_days=failed)
        if not frames:
            continue
        folder = root / "quarterly" / name
        fresh = new_disclosures(name, folder, pd.concat(frames, ignore_index=True))
        keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
        fresh, pending, resolved = resolve_revisions(fresh, keys)
        held = len(pending)
        if held:
            print(f"::warning::{name} held {held} conflicting disclosure rows for review")
            review.mkdir(parents=True, exist_ok=True)
            stamp = hashlib.sha256(pd.util.hash_pandas_object(pending, index=False).values.tobytes())
            target = review / f"{stamp.hexdigest()}.parquet"
            if not target.exists():
                write_atomic_parquet(pending, target)
        if not fresh.empty:
            if (pd.to_datetime(fresh.pub_date).dt.date > through).any():
                raise ValueError("Future disclosure")
            validate_addition(name, fresh)
            for pub, group in fresh.groupby("pub_date"):
                if date.fromisoformat(str(pub)) > through:
                    raise ValueError("Invalid publication date")
                stamp = hashlib.sha256(
                    pd.util.hash_pandas_object(group, index=False).values.tobytes()
                ).hexdigest()[:16]
                target = folder / f"{pub}_{stamp}.parquet"
                if target.exists():
                    raise ValueError("Refusing to replace existing statements")
                write_atomic_parquet(
                    group, target, schema={f.name: f.dtype for f in DEFAULT_CONTRACTS.get(name).fields}
                )
        report[name].update(appended=len(fresh), conflicting_rows_held=held)
        if resolved:
            report[name]["revisions_resolved"] = resolved
    return report


def run(root: Path, mode: str, requested: str | None, promote: bool) -> dict[str, Any]:
    source = root / "market_data"
    sid = Catalog(root, read_only=True).current_snapshot()
    if not sid:
        raise ValueError("No portable baseline")
    base = fulla_snapshot.read_manifest(root, sid)
    manifest = root / "manifest.json"
    prior = json.loads(manifest.read_text()).get("routine", {}) if manifest.exists() else {}
    if prior.get("snapshot") != sid:
        prior = {}
    observed = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    if promote:
        # Never promote a stale staging run, even if an independent writer has
        # changed a single input since the candidate was generated.
        fulla_snapshot.verify(root, source)
    feed = fulla_sessions.update(source, mode, requested, 5)
    for name, info in feed["tables"].items():
        for day in info["appended"]:
            shard = source / "daily" / name / (day.replace("-", "_") + ".parquet")
            validate_addition(name, pq.read_table(shard).to_pandas())
    extra = {}
    if mode in ("weekly", "monthly") and not promote and not requested:
        extra = weekly(
            source,
            date.fromisoformat(feed["through"]),
            38 if mode == "monthly" else 16,
            TushareProvider(min_interval_sec=0.3, timeout=12, max_retries=2),
            backlog=prior.get("disclosures"),
        )
    supplement = {}
    if not promote and not requested:
        supplement = fulla_supplement.update(
            source, date.fromisoformat(feed["through"]), mode, observed, priority=prior.get("deferred", [])
        )
    current = fulla_snapshot.build(root, source)
    if current != fulla_snapshot.build(root, source):
        raise ValueError("Repeat import produced another version")
    verification = fulla_snapshot.verify(root, source)
    if any(verification["by_table"][name] < n for name, n in base["metadata"]["rows"].items()):
        raise ValueError("Partition history shrank")
    for name, stats in verification["latest"].items():
        if stats["day"] != feed["tables"][name]["through"]:
            raise ValueError(f"{name}: read path has stale rows")
    actual = feed["tables"]["stock_daily"]["through"]
    audit = fulla_coverage.coverage(
        source, dict(feed, through=actual), extra, supplement, verification["by_table"]
    )
    if requested or promote:
        for name, info in prior.get("coverage", {}).items():
            if name not in fulla_sessions.APIS:
                audit[name] = dict(info, rows=audit[name]["rows"])
    health = classify(audit)
    summary = refresh_manifest(source, manifest, snapshot_id=current)
    if (not promote and not requested) or prior:
        # Advisory retry state is valid only for its own published snapshot.
        state = dict(prior, snapshot=current, through=actual, health=health)
        state["coverage"] = audit
        deferred = set(prior.get("deferred", [])) - supplement.keys()
        state["deferred"] = sorted(deferred | {k for k, v in supplement.items() if v["state"] == "deferred"})
        if mode in ("weekly", "monthly") and not promote and not requested:
            state["wide_retry"] = sorted(
                set(health["retry"] + health["missing"]) - set(fulla_supplement.DAILY)
            )
            state["retry_mode"] = mode if state["wide_retry"] else None
            state["disclosures"] = {k: v["retry_days"] for k, v in extra.items() if v.get("retry_days")}
            state["weekly"] = str(observed)
            if mode == "monthly":
                state["monthly"] = str(observed)
        doc = json.loads(manifest.read_text())
        doc["routine"] = state
        write_text_atomic(manifest, json.dumps(doc, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    return {
        "mode": mode,
        "source_snapshot": sid,
        "snapshot": current,
        "daily": feed,
        "weekly": extra,
        "coverage": audit,
        "health": health,
        "gate": verification,
        "manifest": summary,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("--mode", default="daily", choices=["daily", "weekly", "monthly"])
    parser.add_argument("--date", default="")
    parser.add_argument("--promote", action="store_true")
    args = parser.parse_args()
    result = run(args.root, args.mode, args.date or None, args.promote)
    text = json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False)
    write_text_atomic(Path(os.environ["REPORT_JSON"]), text + "\n")
    print(text)


if __name__ == "__main__":
    main()
