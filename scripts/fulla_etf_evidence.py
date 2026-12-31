"""Recover conservative ETF-share visibility from immutable FullA manifests.

A hash match proves the exact bytes existed by the snapshot commit. It proves
neither the original v1 collection time nor an exchange announcement. Never use
filenames, filesystem times, or the historical trade day to reconstruct either.
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from qdata.time_utils import SHANGHAI_TZ, parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_metrics import _replace
from scripts.fulla_panels import _metadata
from scripts.fulla_snapshot import digest

TABLE = "etf_share_flow"
SNAPSHOT = re.compile(r"snap_(\d{14})_[a-f0-9]{10}")


def _receipt(path, now):
    doc = json.loads(path.read_text(encoding="utf-8"))
    identity = SNAPSHOT.fullmatch(path.stem)
    if not identity or doc["snapshot_id"] != path.stem or doc["status"] != "COMMITTED":
        raise ValueError("Invalid snapshot identity")
    created = datetime.fromisoformat(doc["created_at"].replace("Z", "+00:00"))
    if (
        created.tzinfo is None
        or created > now
        or created.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S") != identity[1]
    ):
        raise ValueError("Invalid snapshot creation time")
    meta = doc["metadata"]
    if meta.get("source") != "FullA" or not isinstance(meta["fulla_files"], dict):
        raise ValueError("Invalid FullA manifest")
    return created.astimezone(SHANGHAI_TZ), meta["fulla_files"]


def _evidence(source, paths):
    folder = source.parent / "snapshots"
    current = (folder / "CURRENT").read_text(encoding="utf-8").strip()
    if not SNAPSHOT.fullmatch(current):
        raise ValueError("Invalid CURRENT")
    now = datetime.now(timezone.utc)
    last, inventory = _receipt(folder / f"{current}.json", now)
    hashes = {p.relative_to(source).as_posix(): digest(p) for p in paths}
    if any(inventory.get(k) != h for k, h in hashes.items()):
        raise ValueError("Unverified ETF share shard in CURRENT")
    proof = {k: (last, current, h) for k, h in hashes.items()}
    # Historical manifests can be absent from an isolated staging tree. In
    # that case CURRENT is the earliest defensible upper bound in this job.
    for path in folder.glob("snap_*.json"):
        if path.stem == current:
            continue
        try:
            stamp, old = _receipt(path, now)
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
        for rel, content in hashes.items():
            if stamp < proof[rel][0] and old.get(rel) == content:
                proof[rel] = (stamp, path.stem, content)
    return current, proof


def _repair(data, proof, start, stop, report):
    days = parse_date_series(data.date, errors="raise")
    ann = parse_date_series(data.ann_date)
    visible = parse_date_series(data.available_at, errors="raise")
    amount = pd.to_numeric(data.fd_share, errors="coerce")
    codes = data.etf_code.astype("string").str.strip()
    ambiguous = pd.DataFrame({"day": days, "code": codes}).duplicated(keep=False)
    receipt_days = pd.to_datetime(data["_path"].map({k: v[0].date() for k, v in proof.items()}))
    in_scope = days.between(pd.Timestamp(start), pd.Timestamp(stop))
    # Same-day announcements can never be visible before T+1 08:00.
    # An existing value can only move later, never to an earlier vintage.
    early = ann.eq(days) & visible.eq(days)
    needs = in_scope & (data.available_at.isna() | early)
    # Preserve existing later visibility and any stronger timestamp
    # columns on old imports. A second version of an existing business key
    # requires separate review, even if its quantity matches.
    protected = data.reindex(columns=["known_at", "first_seen_at", "observed_at"]).notna().any(axis=1)
    valid = (
        needs
        & ~protected
        & ~ambiguous
        & codes.notna()
        & codes.ne("")
        & np.isfinite(amount)
        & amount.ge(0)
        & days.le(receipt_days)
    ).fillna(False)
    announced = valid & ann.between(days, receipt_days)
    witnessed = valid & data.ann_date.isna()
    keep = announced | witnessed
    # Bound the publication-based route by the bundle's trade-date T+1 floor.
    result = visible.copy()
    result.loc[announced] = ann.where(ann.gt(days), days + pd.Timedelta(days=1)).loc[announced]
    result.loc[witnessed] = (receipt_days + pd.Timedelta(days=1)).loc[witnessed]
    report.update(
        sampled_rows=int(in_scope.sum()),
        missing_publication=int((in_scope & data.ann_date.isna()).sum()),
        already_visible=int((in_scope & visible.notna() & ~early).sum()),
        delayed_rows=int((keep & early).sum()),
        filled_rows=int((keep & ~early).sum()),
        source_announced=int(announced.sum()),
        observation_only=int(witnessed.sum()),
        unresolved_rows=int((needs & ~keep).sum()),
        duplicate_rows_held=int((needs & ambiguous).sum()),
    )
    data["_fill"] = keep
    data["_value"] = result
    data["_method"] = np.where(announced, "source_announcement", "snapshot_upper_bound_plus_one_day")


def _annotate(table, rows, receipt):
    stamp, sid, file_hash = receipt
    filled = rows["_fill"]
    # Preserve the representation and precision of values outside the repair.
    if "available_at" in table.column_names and not pa.types.is_null(table["available_at"].type):
        old = table["available_at"]
        if pa.types.is_string(old.type) or pa.types.is_large_string(old.type):
            dates = rows["_value"].dt.strftime("%Y-%m-%d")
        elif pa.types.is_date(old.type):
            dates = rows["_value"]
        else:
            raise ValueError("Cannot merge date visibility into stronger timestamps")
        replacement = pc.if_else(pa.array(filled), pa.array(dates, type=old.type, from_pandas=True), old)
        table = table.set_column(table.column_names.index("available_at"), "available_at", replacement)
    else:
        table = _replace(table, "available_at", rows["_value"], pa.date32())
    for field, value in (
        ("_share_availability_source", rows["_method"]),
        ("_share_receipt_snapshot", sid),
        ("_share_receipt_time", stamp.isoformat()),
        ("_share_receipt_sha256", file_hash),
    ):
        values = rows.reindex(columns=[field])[field].astype("string")
        values.loc[filled] = value.loc[filled] if isinstance(value, pd.Series) else value
        table = _replace(table, field, values, pa.string())
    return table


def run(source: Path, start, stop, client=None):
    """Repair only the compatibility tree, preserving all source rows and announcement dates."""
    if start > stop:
        raise ValueError("Invalid evidence interval")
    paths = files_for(source, TABLE)
    if not paths:
        return []
    current, proof = _evidence(source, paths)
    report = _metadata(source, TABLE)
    report.update(maintenance="etf_evidence", source_snapshot=current, receipt_snapshots=[])
    frames = []
    for path in paths:
        frame = pq.ParquetFile(path).read().to_pandas()
        if not {"date", "etf_code", "fd_share"} <= set(frame):
            raise ValueError("Incomplete ETF share schema")
        for key in ("ann_date", "available_at"):
            if key not in frame:
                frame[key] = pd.NaT
        frame["_path"] = path.relative_to(source).as_posix()
        frames.append(frame)
    data = pd.concat(frames, ignore_index=True)
    _repair(data, proof, start, stop, report)
    with TemporaryDirectory(dir=source, prefix=".share-proof-") as work:
        pending: list[tuple[Path, Path]] = []
        for rel, rows in data.groupby("_path", sort=False):
            if not rows["_fill"].any():
                continue
            path = source / rel
            receipt = proof[rel]
            original = pq.ParquetFile(path).read()
            updated = _annotate(original, rows.reset_index(drop=True), receipt)
            staged = Path(work) / f"{len(pending)}.parquet"
            pq.write_table(updated, staged, compression="zstd")
            if not pq.ParquetFile(staged).read().equals(updated):
                raise ValueError("ETF share evidence readback failed")
            pending.append((staged, path))
            report["replaced_files"].append(rel)
            report["receipt_snapshots"].append(receipt[1])
        report["receipt_snapshots"] = sorted(set(report["receipt_snapshots"]))
        if (source.parent / "snapshots/CURRENT").read_text(encoding="utf-8").strip() != current or any(
            digest(path) != proof[path.relative_to(source).as_posix()][2] for path in paths
        ):
            raise ValueError("ETF share source changed during verification")
        for staged, path in pending:
            os.replace(staged, path)
    return [report]
