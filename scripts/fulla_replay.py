"""Repeat provider calls on a disposable, snapshot-bound sample without altering Drive."""

import argparse
import json
import re
import shutil
import subprocess
import tempfile
from datetime import date
from pathlib import Path

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import TushareProvider
from scripts.fulla_cycle import fulla_sessions, validate_addition, weekly
from scripts.fulla_health import CALENDAR, SHARD
from scripts.fulla_snapshot import digest
from scripts.routine_update import WEEKLY_EXTRA_DATASETS


def sample_files(hashes: dict[str, str]) -> list[str]:
    """Select only known shard paths from the committed archive, including calendar extensions."""
    names = sorted(f for f in hashes if CALENDAR.fullmatch(f))
    if "meta/trading_calendar.parquet" not in names:
        raise ValueError("Missing base trading calendar")
    for name in fulla_sessions.APIS:
        shards = sorted(f for f in hashes if SHARD.fullmatch(f) and f.split("/")[1] == name)
        if len(shards) < 2:
            raise ValueError("Need two daily shards for " + name)
        names.extend(shards[-7:])
    for name in WEEKLY_EXTRA_DATASETS:
        shards = sorted(f for f in hashes if re.fullmatch(rf"quarterly/{name}/[\w.-]+\.parquet", f))
        if not shards:
            raise ValueError("Missing disclosure history for " + name)
        names.extend(shards)
    return names


def download(source: Path, lake: str) -> None:
    def cat(path: str) -> str:
        return subprocess.check_output(
            ["rclone", "cat", f"{lake}/snapshots/{path}", "--retries", "5"], text=True, timeout=120
        )

    sid = cat("CURRENT").strip()
    if not re.fullmatch(r"snap_\d{14}_[0-9a-f]{10}", sid):
        raise ValueError("Invalid CURRENT")
    doc = json.loads(cat(sid + ".json"))
    if doc["snapshot_id"] != sid or doc["status"] != "COMMITTED" or not doc["partitions"]:
        raise ValueError("Invalid published manifest")
    hashes = doc["metadata"]["fulla_files"]
    names = sample_files(hashes)
    source.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        required = Path(tmp) / "required"
        required.write_text("".join(f"{name}\n" for name in names))
        subprocess.run(
            [
                "rclone",
                "copy",
                lake + "/market_data",
                str(source),
                "--files-from",
                str(required),
                "--transfers",
                "12",
                "--retries",
                "5",
            ],
            check=True,
        )
    for name in names:
        if digest(source / name) != hashes[name]:
            raise ValueError("Published checksum mismatch for " + name)
    print("Verified sample from", sid, "files", len(names))


def replay(source: Path) -> None:
    # Never move files in the source sample, even if the provider call fails.
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp) / "market_data"
        shutil.copytree(source, work)
        _replay(work)


def _replay(source: Path) -> None:
    stock = sorted((source / "daily/stock_daily").glob("????_??_??.parquet"))
    through = date.fromisoformat(stock[-1].stem.replace("_", "-"))
    # Bound replay to CURRENT even if today's providers have not published yet.
    sessions = fulla_sessions.sessions(source, through, through.isoformat())
    print("Published through", through)
    expected = {}
    for name in fulla_sessions.APIS:
        folder = source / "daily" / name
        paths = sorted(folder.glob("????_??_??.parquet"))
        # Margin data is only due on the preceding session. Connect holidays
        # have no shard, so replay the latest observed record, not a synthetic one.
        cutoff = sessions[-2] if name == "margin_trading" else sessions[-1]
        paths = [p for p in paths if p.stem.replace("_", "-") <= cutoff]
        if len(paths) < 2:
            raise ValueError("Missing replay baseline for " + name)
        targets = [paths[-1]]
        if name == "stock_daily" and len(paths) >= 4 and paths[-3].stem.replace("_", "-") in sessions[-5:]:
            # Exercise a gap behind the high-water mark, not just a missing tail.
            targets.append(paths[-3])
        for path in targets:
            expected[path] = pd.read_parquet(path, columns=list(DEFAULT_CONTRACTS.get(name).storage_key))
            path.rename(path.with_suffix(".original"))
    feed = fulla_sessions.update(source, "daily", None, 5, as_of=through)
    if feed["through"] != through.isoformat():
        raise ValueError("Replay did not reach the published session")
    errors = {}
    for name, stats in feed["tables"].items():
        for day in stats["appended"]:
            path = source / "daily" / name / (day.replace("-", "_") + ".parquet")
            try:
                replayed = pd.read_parquet(path)
                validate_addition(name, replayed)
                if path in expected:
                    original = expected.pop(path)
                    keys = list(original)
                    if not original.sort_values(keys, ignore_index=True).equals(
                        replayed[keys].sort_values(keys, ignore_index=True)
                    ):
                        raise ValueError("Different key set from prior run")
                print("Verified", name, day, len(replayed))
            except (ValueError, FileNotFoundError) as exc:
                errors[f"{name}/{day}"] = str(exc)
                print("::error::", name, day, exc)
    for path in expected:
        errors[path.relative_to(source).as_posix()] = "Provider did not reproduce published shard"
    disclosures = weekly(source, through, 10, TushareProvider(min_interval_sec=0.3))
    print("Disclosures", disclosures)
    for name, info in disclosures.items():
        if info.get("warning"):
            errors[name] = info["warning"]
    if errors:
        raise ValueError(errors)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("--download", metavar="LAKE", help="Download and verify sample only")
    args = parser.parse_args()
    if args.download:
        download(args.source, args.download)
    else:
        replay(args.source)
