"""Independent, read-only freshness check of a published FullA manifest."""

from __future__ import annotations

import hashlib
import io
import json
import re
import subprocess
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from scripts.fulla_sessions import APIS, MIN_ROWS

CALENDAR = re.compile(r"meta/trading_calendar(?:/extra_[0-9a-f]{24})?\.parquet")
SHARD = re.compile(r"daily/([a-z_]+)/(\d{4}_\d{2}_\d{2})\.parquet")


def download(lake, hashes, names):
    """Select and check only immutable entries from this exact snapshot."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        paths = root / "required"
        for name in names:
            if not CALENDAR.fullmatch(name) and not SHARD.fullmatch(name):
                raise ValueError("Unsafe file name")
        paths.write_text("".join(f"{name}\n" for name in names))
        subprocess.run(
            [
                "rclone",
                "copy",
                lake + "/market_data",
                tmp,
                "--files-from",
                str(paths),
                "--no-traverse",
                "--transfers",
                "6",
                "--retries",
                "4",
            ],
            check=True,
            timeout=300,
        )
        for name in names:
            raw = (root / name).read_bytes()
            if hashlib.sha256(raw).hexdigest() != hashes[name]:
                raise ValueError(f"File checksum mismatch: {name}")
            yield name, pq.ParquetFile(io.BytesIO(raw))


def verify_sessions(lake, doc, today, reader=download, *, counts=None):
    hashes = doc["metadata"]["fulla_files"]
    names = [p for p in hashes if CALENDAR.fullmatch(p)]
    if not names:
        raise ValueError("Published calendar missing")
    cal = pd.concat(
        [f.read(columns=["date", "is_trading_day"]).to_pandas() for _, f in reader(lake, hashes, names)]
    )
    dates = pd.to_datetime(cal.date).dt.date
    if dates.max() < today:
        raise ValueError("Calendar expired")
    opened = cal.is_trading_day.astype(str).str.lower().isin({"1", "1.0", "true"})
    sessions = sorted({day for day in dates[opened] if day < today and day.weekday() < 5})
    if len(sessions) < 5:
        raise ValueError("Short calendar")
    required = {}
    for name in APIS:
        eligible = sessions[-2:-1] if name == "margin_trading" else sessions[-1:]
        if name == "north_money":
            eligible = sessions[-5:][::-1]
        for day in eligible:
            rel = f"daily/{name}/{day:%Y_%m_%d}.parquet"
            if rel in hashes:
                required[rel] = (name, day)
                break
        else:
            raise ValueError(f"{name} missing for required session {eligible[0]}")
    checked = {}
    for path, pf in reader(lake, hashes, list(required)):
        name, day = required[path]
        values = pd.to_datetime(pf.read(columns=["date"]).column(0).to_pandas())
        if len(values) < MIN_ROWS.get(name, 1) or not values.dt.date.eq(day).all():
            raise ValueError(f"Invalid {name} observation for {day}")
        checked[name] = day.isoformat()
        if counts is not None:
            counts[name] = len(values)
    if set(checked) != set(APIS):
        raise ValueError("Incomplete sample")
    return checked


def canonical_files(lake, names):
    """Read the sampled year of each main feed on the temporary GitHub runner."""
    with tempfile.TemporaryDirectory() as tmp:
        paths = Path(tmp) / "sample"
        paths.write_text("".join(f"{path}\n" for path in names))
        subprocess.run(
            [
                "rclone",
                "copy",
                lake,
                tmp,
                "--files-from",
                str(paths),
                "--no-traverse",
                "--transfers",
                "6",
                "--retries",
                "4",
            ],
            check=True,
            timeout=420,
        )
        for name in names:
            path = Path(tmp) / name
            with path.open("rb") as stream:
                checksum = hashlib.sha256()
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    checksum.update(chunk)
            yield name, "v_" + checksum.hexdigest()[:24], pq.ParquetFile(path)


def verify_canonical(lake, doc, days, counts, reader=canonical_files):
    """Bind the v2 payload to its content ID and compare the actual day to the source."""
    rows = doc["metadata"]["rows"]
    if set(rows) != {p["dataset"] for p in doc["partitions"]} or any(n <= 0 for n in rows.values()):
        raise ValueError("Inconsistent table inventory")
    paths = {}
    for name, day in days.items():
        year = str(day)[:4]
        match = [p for p in doc["partitions"] if p["dataset"] == name and str(p["partition_value"]) == year]
        if len(match) != 1:
            raise ValueError(f"Missing or duplicated canonical year for {name}")
        part = match[0]
        version = part["version_id"]
        path = f"canonical/dataset={name}/partition={year}/version={version}"
        if name not in APIS or not re.fullmatch("v_[0-9a-f]{24}", version) or path != part["path"]:
            raise ValueError("Invalid canonical manifest path")
        paths[path + "/data.parquet"] = (name, version)
    checked = set()
    for path, actual, pf in reader(lake, list(paths)):
        name, expected = paths[path]
        if expected != actual:
            raise ValueError(f"Canonical checksum mismatch for {name}")
        dates = pd.to_datetime(pf.read(columns=["date"]).column(0).to_pandas())
        if (dates == pd.Timestamp(days[name])).sum() != counts[name]:
            raise ValueError(f"Canonical day count mismatch for {name}")
        checked.add(name)
    if checked != set(APIS):
        raise ValueError("Incomplete canonical sample")


def check_receipt(doc, manifest):
    """Reconcile every registered table in the last update with the committed inventory."""
    from qdata.time_utils import shanghai_today
    from scripts.fulla_status import classify, scheduled_mode

    state = manifest.get("routine", {})
    if not state:
        raise ValueError("No automated refresh receipt in this snapshot")
    if state.get("snapshot") != doc["snapshot_id"] or manifest.get("v2_snapshot_id") != doc["snapshot_id"]:
        raise ValueError("Refresh receipt does not match CURRENT")
    coverage = state["coverage"]
    if set(coverage) != {c.name for c in DEFAULT_CONTRACTS.list()}:
        raise ValueError("Incomplete refresh receipt")
    if {k: v["rows"] for k, v in coverage.items() if v["rows"]} != doc["metadata"]["rows"]:
        raise ValueError("Refresh row totals differ from CURRENT")
    health = classify(coverage)
    print("Refresh review", health["review"])
    print("Fallbacks", health["fallback"])
    pending = sorted(set(health["retry"]) | set(state.get("wide_retry", [])) | set(health["missing"]))
    if pending:
        raise ValueError("Pending datasets: " + ", ".join(pending))
    today = shanghai_today()
    if today.weekday() != 5 and scheduled_mode("daily", today, state) != "daily":
        raise ValueError("Missing weekly or monthly refresh")


def inspection_cutoff(now, doc, *, morning):
    """The 11:43 audit checks the overnight cycle, even if GitHub starts it after close."""
    today = now.date()
    if now.hour < 16:
        return today
    # If the new session is already being published, require the complete set.
    # A missing session from the previous cycle must never be skipped.
    if morning and not any(
        f"daily/{name}/{today:%Y_%m_%d}.parquet" in doc["metadata"]["fulla_files"] for name in APIS
    ):
        print(f"Morning audit delayed. Checking sessions before {today}, not certifying today's update.")
        return today
    return today + timedelta(days=1)


def inspect_published(lake, doc, *, morning=False):
    from scripts.fulla_release import read_receipt

    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    cutoff = inspection_cutoff(now, doc, morning=morning)
    counts = {}
    result = verify_sessions(lake, doc, cutoff, counts=counts)
    print("Checked closed sessions", result)
    verify_canonical(lake, doc, result, counts)
    print("Canonical day counts matched", counts)
    tables = doc["metadata"]["rows"]
    missing = sorted({contract.name for contract in DEFAULT_CONTRACTS.list()} - set(tables))
    print("Tables in published snapshot", len(tables))
    print("Absent from published snapshot", len(missing), ", ".join(missing))
    report = json.loads(read_receipt(lake, doc))
    if report.get("routine", {}).get("through") != result["stock_daily"]:
        raise ValueError("Refresh receipt does not match the verified stock_daily session")
    # Reuse the existing two manifests. This advisory inventory never fetches more data.
    from scripts.fulla_demand import audit, plan, summary

    demand = audit(plan(), doc, report)
    print("\n".join(summary(demand)))
    check_receipt(doc, report)
