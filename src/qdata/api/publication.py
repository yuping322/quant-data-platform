"""Resolve a committed publication once before opening any tables."""

from __future__ import annotations

import json
import os
from pathlib import Path


def _reject_non_finite(token: str) -> object:
    raise ValueError(f"Non-finite JSON constant in qdata publication manifest: {token}")


def publication(root: Path | str | None, snapshot: str = "latest") -> Path | None:
    if root is None:
        return None
    raw_root = str(root).strip()
    if not raw_root:
        raise ValueError("root must be a non-empty path")
    resolved = Path(raw_root).expanduser().resolve()
    if resolved.name in {"market_data", "snapshots"}:
        resolved = resolved.parent
    directory = resolved / "snapshots"
    sid = str(snapshot).strip()
    if sid == "latest":
        sid = os.environ.get("QDATA_SNAPSHOT_ID", "").strip() or "latest"
    if sid == "latest":
        if not directory.exists() and not (resolved / "canonical").exists():
            return None
        sid = (directory / "CURRENT").read_text(encoding="utf-8-sig").strip()
    if (
        not sid
        or sid in {".", "..", "latest"}
        or Path(sid).name != sid
        or any(ch in sid for ch in ("\\", "/", "\x00", "\n", "\r"))
    ):
        raise ValueError(f"Invalid qdata snapshot id {sid!r}")
    path = directory / f"{sid}.json"
    manifest = json.loads(
        path.read_text(encoding="utf-8-sig"),
        parse_constant=_reject_non_finite,
    )
    partitions = manifest.get("partitions") if isinstance(manifest, dict) else None
    if (
        not isinstance(manifest, dict)
        or manifest.get("snapshot_id") != sid
        or manifest.get("status") != "COMMITTED"
        or not isinstance(partitions, list)
        or len(partitions) == 0
    ):
        raise ValueError(f"Invalid qdata publication: {path}")
    return path
