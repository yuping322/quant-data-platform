"""Classify canonical versions against every retained portable snapshot. No deletion."""

from __future__ import annotations

import json
import re
from pathlib import Path

from scripts.fulla_release import SID

VERSION = re.compile(r"dataset=[a-z]\w*/partition=(?:all|\d{4}(?:-\d\d){0,2})/version=v_[0-9a-f]{24}")


def assess(root: Path, active: str, sizes: dict[str, int]) -> dict[str, int]:
    if not SID.fullmatch(active) or not (root / f"{active}.json").is_file():
        raise ValueError("Missing current snapshot")
    references: set[str] = set()
    live: set[str] = set()
    retained = 0
    for path in sorted(root.glob("snap_*.json")):
        doc = json.loads(path.read_text())
        if not SID.fullmatch(path.stem) or path.stem != doc["snapshot_id"] or not doc["partitions"]:
            raise ValueError("Unrecognized snapshot")
        retained += 1
        for part in doc["partitions"]:
            version = part["path"].removeprefix("canonical/")
            if not VERSION.fullmatch(version):
                raise ValueError("Unexpected canonical path")
            references.add(version)
            if path.stem == active:
                live.add(version)
    stored = {k.removesuffix("/_COMMITTED") for k in sizes if k.endswith("/_COMMITTED")}
    if not live <= stored:
        raise ValueError("Active versions missing")
    unused = {p for p in stored - references if VERSION.fullmatch(p)}
    return {
        "snapshots": retained,
        "active": len(live),
        "protected_by_history": len((references - live) & stored),
        "missing_historical_versions": len(references - stored),
        "unreferenced_for_review": len(unused),
        "unreferenced_bytes": sum(size for key, size in sizes.items() if key.rsplit("/", 1)[0] in unused),
    }
