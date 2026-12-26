"""Tests for export_legacy_view backward-compatible coarse Parquet projection."""

from __future__ import annotations

from pathlib import Path

from kernel_fixtures import calendar_frame, daily_frame, service_with

from qdata.migration import compare_legacy, export_legacy_view


def test_export_legacy_view_round_trip_and_incremental_skip(tmp_path: Path):
    qdata_root = tmp_path / "qdata"
    legacy_out = tmp_path / "market_data"

    days = ("2025-12-31", "2026-01-02")
    service = service_with(
        qdata_root,
        {
            "trading_calendar::fixture.cal": {"2026-01-05": calendar_frame(days, fetch_date="2026-01-05")},
            "stock_daily::fixture.daily": {
                "2025-12-31": daily_frame("2025-12-31", close=10.0),
                "2026-01-02": daily_frame("2026-01-02", close=12.0),
            },
        },
    )
    service.run(service.plan(["trading_calendar"], start="2026-01-05", end="2026-01-05", mode="full"))
    service.run(
        service.plan(
            ["stock_daily"], start="2025-12-31", end="2026-01-02",
            mode="incremental", partition_granularity="year",
        )
    )

    r1 = export_legacy_view(qdata_root, legacy_out, datasets=["stock_daily"], incremental=True)
    assert r1.exported_shards == 2
    assert r1.skipped_shards == 0
    assert (legacy_out / "daily" / "stock_daily" / "2025.parquet").is_file()
    assert (legacy_out / "daily" / "stock_daily" / "2026.parquet").is_file()

    # Second run with no snapshot change skips both shards
    r2 = export_legacy_view(qdata_root, legacy_out, datasets=["stock_daily"], incremental=True)
    assert r2.exported_shards == 0
    assert r2.skipped_shards == 2

    # Round-trip parity check
    diff_report = compare_legacy(legacy_root=legacy_out, qdata_root=qdata_root, datasets=["stock_daily"])
    assert diff_report.matched, diff_report.summary()
