"""Gate the 15 FullA session feeds and the weekly disclosure refresh before publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import ProviderRequest, TushareProvider
from qdata.quality.rules import check_frame_value_sanity, check_primary_key_duplicates
from qdata.storage._parquet import write_atomic_parquet
from scripts import fulla_sessions, fulla_snapshot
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


def weekly(root: Path, through: date, days: int, provider: Any) -> dict[str, Any]:
    report: dict[str, Any] = {}
    for name in WEEKLY_EXTRA_DATASETS:
        frames = []
        for delta in range(days):
            day = through - timedelta(days=delta)
            response = provider.fetch(ProviderRequest(dataset=name, start=day, end=day))
            if response.error:
                # A source outage must not overwrite existing statements or
                # block unrelated daily bars. Explicitly mark a degraded feed.
                report[name] = {"warning": "Provider unavailable", "day": day.isoformat()}
                print(f"::warning::{name} disclosure query unavailable on {day}, retaining history")
                break
            if response.data is not None and not response.data.empty:
                if len(response.data) >= 5000:
                    raise ValueError(f"{name}: possible truncated response")
                frames.append(response.data)
        if name in report:
            continue
        if not frames:
            report[name] = {"appended": 0}
            continue
        folder = root / "quarterly" / name
        fresh = new_disclosures(name, folder, pd.concat(frames, ignore_index=True))
        keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
        conflicts = fresh.duplicated(subset=keys, keep=False)
        # Do not guess which version of simultaneous disclosures is authoritative.
        # Neither variant is published. Subsequent queries retry the same dates.
        held = int(conflicts.sum())
        if held:
            print(f"::warning::{name} held {held} conflicting disclosure rows for review")
            fresh = fresh.loc[~conflicts]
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
        report[name] = {"appended": len(fresh), "conflicting_rows_held": held}
    return report


def run(root: Path, mode: str, requested: str | None, promote: bool) -> dict[str, Any]:
    source = root / "market_data"
    sid = Catalog(root, read_only=True).current_snapshot()
    if not sid:
        raise ValueError("No portable baseline")
    base = fulla_snapshot.read_manifest(root, sid)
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
            31 if mode == "monthly" else 10,
            TushareProvider(min_interval_sec=0.3),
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
    summary = refresh_manifest(source, root / "manifest.json", snapshot_id=current)
    return {
        "mode": mode,
        "source_snapshot": sid,
        "snapshot": current,
        "daily": feed,
        "weekly": extra,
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
    text = json.dumps(result, indent=2, ensure_ascii=False)
    Path(os.environ["REPORT_JSON"]).write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
