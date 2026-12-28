"""Resolve a committed publication once before opening any tables."""

from __future__ import annotations

import json
import os
from pathlib import Path


def publication(root: Path | None, snapshot: str = "latest") -> Path | None:
    if root is None:
        return None
    root = root.expanduser()
    if root.name in {"market_data", "snapshots"}:
        root = root.parent
    directory = root / "snapshots"
    sid = snapshot
    if sid == "latest":
        sid = os.environ.get("QDATA_SNAPSHOT_ID", "").strip() or "latest"
    if sid == "latest":
        if not directory.exists() and not (root / "canonical").exists():
            return None
        sid = (directory / "CURRENT").read_text(encoding="utf-8").strip()
    if not sid or sid in {".", "..", "latest"} or Path(sid).name != sid or "\\" in sid:
        raise ValueError(f"Invalid qdata snapshot id {sid!r}")
    path = directory / f"{sid}.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or manifest.get("snapshot_id") != sid
        or manifest.get("status") != "COMMITTED"
        or not manifest.get("partitions")
    ):
        raise ValueError(f"Invalid qdata publication: {path}")
    return path
