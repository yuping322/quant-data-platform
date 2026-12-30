"""Gate the 15 FullA session feeds and the disclosure refresh before publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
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


def new_disclosures(name: str, folder: Path, data: pd.DataFrame, *, audit=None) -> pd.DataFrame:
    """Compare the entire publication identity. Keep distinct disclosure dates independent."""
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    if data[keys].isna().any().any():
        raise ValueError(f"{name}: incomplete disclosure key")
    files = sorted(folder.glob("*.parquet"))
    if not files:
        raise ValueError(f"Missing history {name}")
    fields = [] if audit is None else [c for c in data if c not in (*keys, "_revision_flag")]
    return fulla_coverage.unseen(
        folder.parents[1], name, data.drop_duplicates(), files, keys, fields, {} if audit is None else audit
    )


PAGE_SIZE = 5000
REVIEW_LOOKBACK_DAYS = 30


def split_disclosure(provider, name, day, source, prefix):
    """Fallback for ignored offsets. Require a dated universe and reproduce the whole prefix."""
    directory = fulla_coverage.read(source, "stock_info")
    if not {"symbol", "fetch_date", "delist_date", "_source"} <= set(directory):
        raise ValueError("Missing historical security directory")
    dates = pd.to_datetime(directory.fetch_date, errors="raise").dt.date
    current = directory.loc[dates.eq(dates.max())]
    codes = set(current.symbol)
    if (
        dates.max() < day
        or len(codes) < 4000
        or current.symbol.duplicated().any()
        or not current.symbol.astype("string").str.fullmatch(r"[0-9]{6}\.(?:SH|SZ|BJ)", na=False).all()
        or not current._source.eq("stock_basic").fillna(False).all()
        or not current.delist_date.notna().any()
        or not set(directory.symbol.dropna()).issubset(codes)
        or not set(prefix.symbol).issubset(codes)
    ):
        raise ValueError("Unverified security directory")
    return _grouped_disclosure(provider, name, day, sorted(codes), prefix)


def _grouped_disclosure(provider, name, day, codes, prefix):
    frames = []
    for start in range(0, len(codes), 100):
        symbols = tuple(codes[start : start + 100])
        result = provider.fetch(
            ProviderRequest(
                dataset=name,
                start=day,
                end=day,
                instruments=symbols,
                parameters={"include_revision_flag": True},
            )
        )
        if result.error or result.data is None or len(result.data) >= PAGE_SIZE:
            raise ValueError("Incomplete financial security batch")
        if result.data.empty:
            continue
        if set(result.data) != set(prefix) or not result.data.symbol.isin(symbols).all():
            raise ValueError("Inconsistent financial security batch")
        frames.append(result.data[list(prefix)])
    if not frames:
        raise ValueError("Missing original financial rows")
    output = pd.concat(frames, ignore_index=True)
    # An ignored filter, upstream correction or lost prefix is not a valid replay.
    original = pd.util.hash_pandas_object(prefix, index=False).value_counts()
    actual = pd.util.hash_pandas_object(output, index=False).value_counts()
    if (actual.reindex(original.index, fill_value=0) < original).any():
        raise ValueError("Missing original financial rows")
    return output


def disclosure_day(provider, name, day, folder, checkpoint):
    """Only publish a whole day. Resume verified full pages after an interrupted request."""
    parts, seen = [], set()
    offset = 0
    source = folder.parent / "market_data"
    folder = folder / "pages" / name / str(day)
    for page in range(60):
        if page < len(checkpoint):
            fingerprint = checkpoint[page]
            if not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
                raise ValueError("Invalid financial checkpoint")
            path = folder / f"{fingerprint}.parquet"
            if not path.exists() or fulla_snapshot.digest(path) != fingerprint:
                del checkpoint[page:]
                raise ValueError("Unverified financial page")
            frame = pd.read_parquet(path)
        else:
            params = {"include_revision_flag": True}
            if offset:
                params.update(limit=PAGE_SIZE, offset=offset)
            response = provider.fetch(ProviderRequest(dataset=name, start=day, end=day, parameters=params))
            if response.error or response.data is None:
                raise RuntimeError("Unavailable financial response")
            frame = response.data
        if frame.empty:
            break
        if offset and len(frame) > PAGE_SIZE:
            raise ValueError("Ignored financial page size")
        hashes = set(pd.util.hash_pandas_object(frame, index=False))
        if seen.intersection(hashes):
            return split_disclosure(provider, name, day, source, pd.concat(parts, ignore_index=True))
        seen.update(hashes)
        parts.append(frame)
        if len(frame) < PAGE_SIZE:
            break
        if page == len(checkpoint):
            from tempfile import TemporaryDirectory

            folder.mkdir(parents=True, exist_ok=True)
            with TemporaryDirectory(dir=folder) as temp:
                saved = write_atomic_parquet(frame, Path(temp) / "page.parquet")
                fingerprint = fulla_snapshot.digest(saved)
                target = folder / f"{fingerprint}.parquet"
                if not target.exists():
                    os.link(saved, target)
                checkpoint.append(fingerprint)
        offset += len(frame)
    else:
        raise ValueError("Financial page budget")
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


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


def weekly(
    root: Path,
    through: date,
    days: int,
    provider: Any,
    *,
    backlog=None,
    pages=None,
    datasets=None,
    announcement_date=None,
) -> dict[str, Any]:
    report: dict[str, Any] = {}
    selected = WEEKLY_EXTRA_DATASETS if datasets is None else list(dict.fromkeys(datasets))
    if not selected or set(selected) - set(WEEKLY_EXTRA_DATASETS) or days < 0 or (not days and not backlog):
        raise ValueError("Invalid disclosure scope")
    if announcement_date and announcement_date > through:
        raise ValueError("Announcement date after reference session")
    for name in selected:
        checkpoints = dict((pages or {}).get(name, {}))
        frames = []
        review = root.parent / "disclosure_review" / name
        retry_days = {date.fromisoformat(d) for d in (backlog or {}).get(name, [])}
        failed = []
        folder = root / "quarterly" / name
        # Only automatically revisit recent disputes. Immutable evidence remains
        # available for explicit historical trials. Outage checkpoints are separate.
        cutoff = through - timedelta(days=REVIEW_LOOKBACK_DAYS - 1)
        for file in review.glob("*.parquet"):
            pending = pd.read_parquet(file)
            recent = pd.to_datetime(pending.pub_date.astype("string"), format="mixed").dt.date
            pending = pending.loc[recent.between(cutoff, through)]
            if not pending.empty:
                unresolved = new_disclosures(name, folder, pending)
                retry_days.update(
                    pd.to_datetime(unresolved.pub_date.astype("string"), format="mixed").dt.date
                )
        lookback = {through - timedelta(days=i) for i in range(days)}
        dates = [announcement_date] if announcement_date else sorted(lookback | retry_days, reverse=True)
        for index, day in enumerate(dates):
            checkpoint = list(checkpoints.pop(str(day), []))
            try:
                frame = disclosure_day(provider, name, day, review.parent, checkpoint)
            except Exception:
                if checkpoint:
                    checkpoints[str(day)] = checkpoint
                failed.append(day.isoformat())
                print(f"::warning::{name} unavailable or possibly truncated on {day}")
                if len(failed) >= 3:
                    failed.extend(str(d) for d in dates[index + 1 :])
                    break
                continue
            if not frame.empty:
                frames.append(frame)
        report[name] = {"appended": 0}
        if failed:
            report[name].update(warning="Disclosure dates pending", retry_days=failed)
            if checkpoints:
                report[name]["retry_pages"] = checkpoints
        if not frames:
            continue
        folder = root / "quarterly" / name
        keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
        candidates, pending, resolved = resolve_revisions(pd.concat(frames, ignore_index=True), keys)
        fresh = (
            new_disclosures(name, folder, candidates, audit=report[name])
            if not candidates.empty
            else candidates
        )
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
    end = date.fromisoformat(feed["through"])
    retry_only = bool(
        mode == "daily"
        and prior.get("through") == str(end)
        and (prior.get("retry_windows") or prior.get("disclosures"))
    )
    if not promote and not requested and (not retry_only or prior.get("disclosures")):
        extra = weekly(
            source,
            end,
            0 if retry_only else {"daily": 3, "weekly": 16, "monthly": 38}[mode],
            TushareProvider(min_interval_sec=0.3, timeout=12, max_retries=2),
            backlog=prior.get("disclosures"),
            pages=prior.get("disclosure_pages"),
            datasets=list(prior["disclosures"]) if retry_only else None,
        )
    supplement = {}
    if not promote and not requested:
        supplement = fulla_supplement.update(
            source,
            end,
            mode,
            observed,
            priority=prior.get("deferred", []),
            retry_windows=prior.get("retry_windows"),
            disclosures=extra,
            cached_coverage=prior.get("coverage") if prior.get("through") == str(end) else None,
            retry_only=retry_only,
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
    if requested or promote or retry_only:
        for name, info in prior.get("coverage", {}).items():
            if name not in fulla_sessions.APIS and name not in extra and name not in supplement:
                audit[name] = dict(info, rows=audit[name]["rows"])
    health = classify(audit)
    summary = refresh_manifest(source, manifest, snapshot_id=current)
    if (not promote and not requested) or prior:
        # Advisory retry state is valid only for its own published snapshot.
        state = dict(prior, snapshot=current, through=actual, health=health)
        state["coverage"] = audit
        deferred = set(prior.get("deferred", [])) - supplement.keys()
        state["deferred"] = sorted(deferred | {k for k, v in supplement.items() if v["state"] == "deferred"})
        if not promote and not requested:
            windows = fulla_supplement.refresh_plan(
                mode, end, retry_windows=prior.get("retry_windows"), retry_only=retry_only, disclosures=extra
            )
            retry = set(health["retry"] + health["missing"]) & windows.keys()
            state["retry_windows"] = {k: str(end - timedelta(days=windows[k])) for k in sorted(retry)}
            state["wide_retry"] = sorted(retry - set(fulla_supplement.planned("daily")))
            state["retry_mode"] = mode if state["wide_retry"] else None
            state["disclosures"] = {k: v["retry_days"] for k, v in extra.items() if v.get("retry_days")}
            state["disclosure_pages"] = {
                k: v["retry_pages"] for k, v in extra.items() if v.get("retry_pages")
            }
            if mode in ("weekly", "monthly"):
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
