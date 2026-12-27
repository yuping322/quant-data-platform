"""Independent, read-only freshness check of a published FullA manifest."""

from __future__ import annotations

import hashlib
import io
import re
import subprocess
import tempfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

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


def verify_sessions(lake, doc, today, reader=download):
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
    if set(checked) != set(APIS):
        raise ValueError("Incomplete sample")
    return checked


def inspect_published(lake, doc):
    today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    result = verify_sessions(lake, doc, today)
    print("Checked closed sessions", result)
    print("Tables in published snapshot", len(doc["metadata"]["rows"]))
