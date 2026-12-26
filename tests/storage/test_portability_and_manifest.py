"""Portability (B1), coarse partitioning (B2), and manifest-first catalog (B3) tests."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from kernel_fixtures import calendar_frame, daily_frame, service_with

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.catalog import (
    CURRENT_POINTER_NAME,
    Catalog,
    is_month_partition,
    is_temporal_partition,
    is_year_partition,
)


def test_relative_paths_and_move_root(tmp_path: Path):
    src_root = tmp_path / "runner_workspace"
    moved_root = tmp_path / "colab_drive_mount"
    service = service_with(
        src_root,
        {
            "trading_calendar::fixture.cal": {"2025-01-08": calendar_frame(["2025-01-02", "2025-01-03"])},
            "stock_daily::fixture.daily": {
                "2025-01-02": daily_frame("2025-01-02", close=10.0),
                "2025-01-03": daily_frame("2025-01-03", close=11.0),
            },
        },
    )
    cal_plan = service.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full")
    assert service.run(cal_plan).snapshot_id
    plan = service.plan(["stock_daily"], start="2025-01-02", end="2025-01-03", mode="full")
    receipt = service.run(plan)
    assert receipt.snapshot_id

    # Verify manifest and DuckDB store relative POSIX paths (no runner absolute path leaked)
    manifest_path = src_root / "snapshots" / f"{receipt.snapshot_id}.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["partitions"]
    for part in manifest["partitions"]:
        assert not Path(part["path"]).is_absolute(), part["path"]
        assert part["path"].startswith("canonical/"), part["path"]
    pointer_val = (src_root / "snapshots" / CURRENT_POINTER_NAME).read_text(encoding="utf-8").strip()
    assert pointer_val == receipt.snapshot_id

    # Move entire root directory to simulate GitHub Actions -> Google Drive -> Colab
    shutil.move(str(src_root), str(moved_root))
    res = open_client(moved_root).query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-03", columns=("symbol", "date", "close"))
    )
    assert res.status is ResultStatus.COMPLETE
    assert len(res.data) == 4
    assert res.provenance.source_ids == ("fixture.daily",)


def test_manifest_first_read_without_duckdb_and_corrupt_duckdb(tmp_path: Path):
    service = service_with(
        tmp_path,
        {
            "trading_calendar::fixture.cal": {"2025-01-08": calendar_frame(["2025-01-02", "2025-01-03"])},
            "stock_daily::fixture.daily": {
                "2025-01-02": daily_frame("2025-01-02", close=10.0),
                "2025-01-03": daily_frame("2025-01-03", close=11.0),
            },
        },
    )
    service.run(service.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    receipt = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-03", mode="full"))

    # 1. Remove catalog/qdata.duckdb completely -> read-only manifest-first must work with ZERO writes
    duckdb_path = tmp_path / "catalog" / "qdata.duckdb"
    duckdb_path.unlink()
    before = {p: p.stat().st_mtime_ns for p in sorted(tmp_path.rglob("*")) if p.is_file()}
    res = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-03", columns=("symbol", "date", "close"))
    )
    assert res.status is ResultStatus.COMPLETE
    assert res.snapshot_id == receipt.snapshot_id
    assert len(res.data) == 4
    after = {p: p.stat().st_mtime_ns for p in sorted(tmp_path.rglob("*")) if p.is_file()}
    assert after == before

    # 2. Corrupt catalog/qdata.duckdb -> graceful fallback to manifest-first
    duckdb_path.write_bytes(b"corrupted-not-a-duckdb-file")
    res_corrupt = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-03", columns=("symbol", "close"))
    )
    assert res_corrupt.status is ResultStatus.COMPLETE
    assert len(res_corrupt.data) == 4

    # 3. Rebuild DuckDB cleanly from snapshots/
    duckdb_path.unlink()
    rebuilt = Catalog(tmp_path).rebuild_from_snapshots()
    assert rebuilt["current_snapshot"] == receipt.snapshot_id
    assert rebuilt["snapshots"] >= 1
    assert open_client(tmp_path).resolved_snapshot_id == receipt.snapshot_id


def test_coarse_yearly_partition_incremental_merge_and_pruning(tmp_path: Path):
    assert is_year_partition("2026")
    assert is_month_partition("2026-12")
    assert is_temporal_partition("2026")
    assert is_temporal_partition("2026-12")
    assert is_temporal_partition("2026-12-25")

    days = ("2025-12-30", "2025-12-31", "2026-01-02", "2026-01-05")
    service = service_with(
        tmp_path,
        {
            "trading_calendar::fixture.cal": {"2026-01-06": calendar_frame(days, fetch_date="2026-01-06")},
            "stock_daily::fixture.daily": {
                "2025-12-30": daily_frame("2025-12-30", close=10.0),
                "2025-12-31": daily_frame("2025-12-31", close=11.0),
                "2026-01-02": daily_frame("2026-01-02", close=12.0),
                "2026-01-05": daily_frame("2026-01-05", close=13.0),
            },
        },
    )
    service.run(service.plan(["trading_calendar"], start="2026-01-06", end="2026-01-06", mode="full"))

    # First run: ingest 2025 + first day of 2026 with yearly granularity
    p1 = service.plan(
        ["stock_daily"], start="2025-12-30", end="2026-01-02",
        mode="incremental", partition_granularity="year",
    )
    r1 = service.run(p1)
    assert r1.published_partitions == 2  # buckets: 2025 and 2026

    cat = Catalog(tmp_path, read_only=True)
    assert cat.snapshot_partition_values(r1.snapshot_id, "stock_daily") == ["2025", "2026"]

    # Second run: incremental add 2026-01-05 -> only bucket 2026 rewritten, 2025 inherited untouched
    v2025_before = next(
        p["version_id"]
        for p in cat.snapshot_partitions(r1.snapshot_id, "stock_daily")
        if p["partition_value"] == "2025"
    )
    p2 = service.plan(
        ["stock_daily"], start="2025-12-30", end="2026-01-05",
        mode="incremental", partition_granularity="year",
    )
    assert [t.partition_value for t in p2.tasks] == ["2026"]
    assert p2.tasks[0].checkpoint["dates"] == ["2026-01-05"]
    r2 = service.run(p2)
    assert r2.published_partitions == 1
    v2025_after = next(
        p["version_id"]
        for p in cat.snapshot_partitions(r2.snapshot_id, "stock_daily")
        if p["partition_value"] == "2025"
    )
    assert v2025_after == v2025_before

    # Third run: no new dates -> 0 tasks planned
    p3 = service.plan(
        ["stock_daily"], start="2025-12-30", end="2026-01-05",
        mode="incremental", partition_granularity="year",
    )
    assert len(p3.tasks) == 0

    # Query pruning and calendar-verified coverage inside coarse yearly shards
    client = open_client(tmp_path)
    full = client.query(
        DataQuery("stock_daily", start="2025-12-30", end="2026-01-05", columns=("symbol", "date", "close"))
    )
    assert full.status is ResultStatus.COMPLETE
    assert full.coverage.method == "calendar"
    assert len(full.data) == 8

    # Request beyond calendar -> PARTIAL with explicit outside-calendar gap
    over = client.query(
        DataQuery("stock_daily", start="2026-01-02", end="2026-01-10", columns=("symbol", "date", "close"))
    )
    assert over.status is ResultStatus.PARTIAL
    assert any("outside calendar" in m for m in over.coverage.missing_partitions)

    # Pruning skips 2025 when querying 2026 only
    pruned = cat.snapshot_partitions(
        r2.snapshot_id, "stock_daily", partition_min="2026-01-02", partition_max="2026-01-05"
    )
    assert [p["partition_value"] for p in pruned] == ["2026"]


def test_publish_gate_allow_growth_rejects_shrinkage_and_wipeout():
    import pandas as pd

    from qdata.quality import publish_gate

    prev = pd.DataFrame({"x": [1, 2, 3, 4]})
    grown = pd.DataFrame({"x": [1, 2, 3, 4, 5, 6, 7, 8]})
    shrunk = pd.DataFrame({"x": [1]})
    empty = pd.DataFrame({"x": []})

    assert not publish_gate(grown, prev, max_row_change=0.5, allow_growth=False).passed
    assert publish_gate(grown, prev, max_row_change=0.5, allow_growth=True).passed
    assert not publish_gate(shrunk, prev, max_row_change=0.5, allow_growth=True).passed
    assert not publish_gate(empty, prev, max_row_change=0.5, allow_growth=True).passed

