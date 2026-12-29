"""Transport private source pages in a single immutable bundle instead of thousands of Drive requests."""

from __future__ import annotations

import argparse
import os
import re
import shutil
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


def pack(pages, bundles):
    bundles.mkdir(parents=True, exist_ok=True)
    seen = {}
    with TemporaryDirectory(dir=bundles) as tmp:
        tmpfile = Path(tmp) / "pages"
        with ZipFile(tmpfile, "w", compression=ZIP_STORED) as archive:
            for path in sorted(pages.rglob("*.parquet")):
                name = path.relative_to(pages).as_posix()
                if path.is_symlink() or digest(path) != _verify(name, seen):
                    raise ValueError("Corrupt private page")
                archive.write(path, name)
        if seen:
            tmpfile.replace(bundles / (digest(tmpfile) + ".zip"))
    return len(seen)


def unpack(pages, bundles):
    pages.mkdir(parents=True, exist_ok=True)
    seen = {}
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("pack", "unpack"))
    parser.add_argument("pages", type=Path)
    parser.add_argument("bundles", type=Path)
    args = parser.parse_args()
    op = pack if args.command == "pack" else unpack
    print(args.command, op(args.pages, args.bundles), "verified pages")
