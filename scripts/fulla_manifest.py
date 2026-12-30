"""Generate a current compatibility inventory from live Parquet footers."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from qdata.storage._io import write_text_atomic


def scan_lake_stats(market_data_dir: Path) -> dict[str, Any]:
    tables: dict[str, dict[str, int]] = {}
    maximum = 0
    for path in sorted(market_data_dir.rglob("*.parquet")):
        parts = path.relative_to(market_data_dir).parts
        if any(part.startswith((".", "_")) for part in parts):
            continue
        # A flat base and later increments together describe one logical table.
        name = parts[1] if len(parts) >= 3 else path.stem
        stats = tables.setdefault(name, {"files": 0, "rows": 0, "bytes": 0})
        size = path.stat().st_size
        maximum = max(size, maximum)
        stats["files"] += 1
        stats["bytes"] += size
        # Do not issue a receipt for an unreadable shard.
        stats["rows"] += pq.read_metadata(path).num_rows
    return {
        "total_tables": len(tables),
        "total_files": sum(t["files"] for t in tables.values()),
        "total_rows": sum(t["rows"] for t in tables.values()),
        "max_shard_mb": round(maximum / (1024 * 1024), 2),
        "tables": tables,
    }


def refresh_manifest(
    market_data_dir: Path,
    manifest_path: Path,
    *,
    snapshot_id: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Preserve operational state, retire v1 diagnostics and replace all counters atomically."""
    stats = scan_lake_stats(market_data_dir)
    tables = stats.pop("tables")
    current = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    if not isinstance(current, dict):
        raise ValueError("Invalid lake manifest")
    for obsolete in ("v1_snapshot_id", "qa_audit", "shard_redline_mb"):
        current.pop(obsolete, None)
    now = datetime.now(timezone.utc).isoformat()
    current.update(stats, tables=tables, updated_at_utc=now, generated_at=now, summary=stats)
    if snapshot_id:
        current["v2_snapshot_id"] = snapshot_id
    if not dry_run:
        write_text_atomic(
            manifest_path, json.dumps(current, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        )
    return {
        "manifest_path": str(manifest_path),
        "dry_run": dry_run,
        "v2_snapshot_id": current.get("v2_snapshot_id"),
        **stats,
        "updated_at_utc": now,
    }
