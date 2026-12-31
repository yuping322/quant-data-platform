"""Inspect FullA hygiene, or prepare a standalone compatibility copy.

The integrated FullA hygiene maintenance operation handles versioned lakes.
This CLI will never rewrite committed partitions or an active snapshot.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

if __package__ in (None, ""):
    # Preserve the original direct script invocation alongside python -m.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.fulla_coverage import files_for
from scripts.fulla_hygiene import SUPPORTED_DATASETS, _scan, prepare
from scripts.fulla_snapshot import read_manifest


def _inventory(root, name):
    files = files_for(root / "market_data", name)
    if files:
        return files, "compatibility"
    pointer = root / "snapshots" / "CURRENT"
    if pointer.exists():
        snapshot = pointer.read_text(encoding="utf-8").strip()
        if not snapshot.startswith("snap_") or Path(snapshot).name != snapshot:
            raise ValueError("Invalid snapshot pointer")
        manifest = read_manifest(root, snapshot)
        paths = [
            root / part["path"] / "data.parquet" for part in manifest["partitions"] if part["dataset"] == name
        ]
        if any(not p.resolve().is_relative_to(root.resolve() / "canonical") for p in paths):
            raise ValueError("Invalid snapshot partition path")
        return paths, snapshot
    # A detached canonical archive has no current-snapshot semantics.
    folder = root / "canonical" / f"dataset={name}"
    return sorted(folder.rglob("data.parquet")), "physical_versions"


def repair_lake(
    lake_root: str | Path,
    *,
    datasets: tuple[str, ...] = SUPPORTED_DATASETS,
    apply: bool = False,
    start: date = date(1900, 1, 1),
    stop: date | None = None,
) -> dict[str, Any]:
    root = Path(lake_root)
    source = root / "market_data"
    end = stop or datetime.now(ZoneInfo("Asia/Shanghai")).date()
    if not datasets or set(datasets) - set(SUPPORTED_DATASETS) or start > end:
        raise ValueError("Unsupported dataset or invalid interval")
    names = tuple(dict.fromkeys(datasets))
    report: dict[str, Any] = {"lake_root": str(root), "apply": apply, "datasets": {}}
    if apply:
        if any((root / folder).exists() for folder in ("canonical", "snapshots", "catalog")):
            raise ValueError("Use the FullA hygiene backfill for a versioned lake")
        rows = prepare(source, start, end, names)
        report["datasets"] = {r["table"]: r for r in rows}
    else:
        for name in names:
            paths, scope = _inventory(root, name)
            report["datasets"][name] = dict(_scan(paths, name, start, end), scope=scope)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-root", required=True, help="FullA root containing market_data or canonical")
    parser.add_argument("--datasets", default=",".join(SUPPORTED_DATASETS))
    parser.add_argument("--start", type=date.fromisoformat, default=date(1900, 1, 1))
    parser.add_argument("--stop", type=date.fromisoformat)
    parser.add_argument("--apply", action="store_true", help="Repair a disposable market_data copy only")
    args = parser.parse_args(argv)
    result = repair_lake(
        args.lake_root,
        datasets=tuple(d.strip() for d in args.datasets.split(",") if d.strip()),
        apply=args.apply,
        start=args.start,
        stop=args.stop,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
