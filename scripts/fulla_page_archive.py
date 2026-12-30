"""Transport private source pages in a single immutable bundle instead of thousands of Drive requests."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_STORED, ZipFile

from scripts.fulla_snapshot import digest

PAGE = re.compile(r"([a-f0-9]{2})/([a-f0-9]{64})\.([a-f0-9]{64})\.parquet")


def _verify(name, seen):
    match = PAGE.fullmatch(name)
    if not match or match[1] != match[2][:2]:
        raise ValueError("Unexpected private page name")
    if seen.setdefault(match[2], match[3]) != match[3]:
        raise ValueError("Conflicting private pages")
    return match[3]


def pack(pages, bundles, *, baseline=None):
    """Skip only verified pages already stored in this exact remote scope."""
    existing = set(baseline.read_text().splitlines()) if baseline is not None else set()
    added = 0
    bundles.mkdir(parents=True, exist_ok=True)
    seen: dict[str, str] = {}
    with TemporaryDirectory(dir=bundles) as tmp:
        tmpfile = Path(tmp) / "pages"
        with ZipFile(tmpfile, "w", compression=ZIP_STORED) as archive:
            for path in sorted(pages.rglob("*.parquet")):
                name = path.relative_to(pages).as_posix()
                if path.is_symlink() or digest(path) != _verify(name, seen):
                    raise ValueError("Corrupt private page")
                if name in existing:
                    continue
                archive.write(path, name)
                added += 1
        if added:
            tmpfile.replace(bundles / (digest(tmpfile) + ".zip"))
    return added


def unpack(pages, bundles):
    pages.mkdir(parents=True, exist_ok=True)
    seen: dict[str, str] = {}
    for old in pages.rglob("*.parquet"):
        if old.is_symlink() or digest(old) != _verify(old.relative_to(pages).as_posix(), seen):
            raise ValueError("Corrupt legacy page")
    for path in sorted(bundles.glob("*.zip")):
        if path.is_symlink() or path.stem != digest(path):
            raise ValueError("Corrupt private bundle")
        with ZipFile(path) as archive:
            for info in archive.infolist():
                checksum = _verify(info.filename, seen)
                if (
                    info.compress_type != ZIP_STORED
                    or info.file_size <= 0
                    or info.file_size > 512 * 1024 * 1024
                ):
                    raise ValueError("Invalid private page size or format")
                target = pages / info.filename
                if not target.resolve().is_relative_to(pages.resolve()):
                    raise ValueError("Invalid private page path")
                if target.exists():
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                with TemporaryDirectory(dir=target.parent) as temp:
                    tmp = Path(temp) / "new"
                    with archive.open(info) as source, tmp.open("xb") as out:
                        shutil.copyfileobj(source, out)
                    if digest(tmp) != checksum:
                        raise ValueError("Bundled page digest mismatch")
                    os.link(tmp, target)
    return len(seen)


def _daily_key(day, offset):
    query = [1, "daily_basic", {"trade_date": day.strftime("%Y%m%d"), "limit": 5000, "offset": offset}]
    return hashlib.sha256(
        json.dumps(query, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def import_complete_days(pages, bundles, start, stop):
    """Do not mix pages from different days within the same historical response."""
    import pyarrow.parquet as pq

    if not list(bundles.glob("*.zip")) or start > stop:
        raise ValueError("Missing sealed historical archive or invalid dates")
    count = 0
    with TemporaryDirectory(dir=pages.parent) as stage:
        root = Path(stage)
        unpack(root, bundles)
        files = {p.name.split(".")[0]: p for p in root.rglob("*.parquet")}
        for i in range((stop - start).days + 1):
            day = start + timedelta(days=i)
            selected = []
            for offset in range(0, 20000, 5000):
                key = _daily_key(day, offset)
                source = files.get(key)
                if not source or list((pages / key[:2]).glob(f"{key}.*.parquet")):
                    break
                rows = pq.read_metadata(source).num_rows
                if not 0 < rows <= 5000:
                    raise ValueError("Invalid page count")
                selected.append(source)
                if rows < 5000:
                    for path in selected:
                        target = pages / path.relative_to(root)
                        target.parent.mkdir(parents=True, exist_ok=True)
                        os.link(path, target)
                        count += 1
                    break
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("pack", "unpack", "sealed"))
    parser.add_argument("pages", type=Path)
    parser.add_argument("bundles", type=Path)
    parser.add_argument("--baseline", type=Path)
    args = parser.parse_args()
    if args.command == "sealed":
        total = import_complete_days(
            args.pages,
            args.bundles,
            date.fromisoformat(os.environ["FULLA_START_DATE"]),
            date.fromisoformat(os.environ["FULLA_END_DATE"]),
        )
    elif args.command == "pack":
        total = pack(args.pages, args.bundles, baseline=args.baseline)
    else:
        total = unpack(args.pages, args.bundles)
    print(args.command, total, "verified pages")
