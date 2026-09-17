"""Legacy import and the double-run diff that has to precede any reader switch."""
from __future__ import annotations

import pandas as pd
import pytest
from kernel_fixtures import daily_frame

from qdata.api import DataQuery, open_client
from qdata.catalog import Catalog
from qdata.migration import compare_frames, compare_legacy, migrate_legacy, read_legacy


@pytest.fixture
def legacy_tree(tmp_path):
    """A minimal stand-in for the analysis_v2 parquet layout."""
    root = tmp_path / "legacy" / "market_data"
    for day in ("2025-01-02", "2025-01-03"):
        target = root / "daily" / "stock_daily" / f"date={day}"
        target.mkdir(parents=True)
        daily_frame(day).to_parquet(target / "part-0.parquet", index=False)
    return root


def test_dry_run_reports_without_writing(tmp_path, legacy_tree):
    destination = tmp_path / "qdata"
    report = migrate_legacy(legacy_tree, destination, dry_run=True)
    assert report.datasets["stock_daily"]["files"] == 2
    assert not destination.exists()


def test_migration_publishes_a_readable_snapshot(tmp_path, legacy_tree):
    destination = tmp_path / "qdata"
    report = migrate_legacy(legacy_tree, destination)
    assert report.snapshot_id
    assert report.datasets["stock_daily"]["partitions"] == 2
    assert report.datasets["stock_daily"]["rows"] == 4

    result = open_client(destination).query(DataQuery("stock_daily", columns=("symbol", "date", "close")))
    assert len(result.data) == 4
    assert result.provenance.source_ids == ("legacy.parquet.import",)


def test_migrated_cells_are_marked_unknown_legacy(tmp_path, legacy_tree):
    destination = tmp_path / "qdata"
    migrate_legacy(legacy_tree, destination)
    catalog = Catalog(destination, read_only=True)
    part = catalog.snapshot_partitions(catalog.current_snapshot(), "stock_daily")[0]
    state = pd.read_parquet(f"{part['path']}/field_state.parquet")
    # Nobody recorded which source these cells came from, and the migration does
    # not pretend otherwise.
    assert set(state["state"]) == {"UNKNOWN_LEGACY"}


def test_migration_quarantines_a_file_that_fails_its_contract(tmp_path, legacy_tree):
    bad = legacy_tree / "daily" / "stock_daily" / "date=2025-01-06"
    bad.mkdir(parents=True)
    broken = pd.concat([daily_frame("2025-01-06"), daily_frame("2025-01-06")], ignore_index=True)
    broken.to_parquet(bad / "part-0.parquet", index=False)

    report = migrate_legacy(legacy_tree, tmp_path / "qdata")
    assert any("duplicate primary keys" in q for q in report.quarantine), report.quarantine
    assert report.datasets["stock_daily"]["partitions"] == 2, "the bad partition was not published"


def test_compare_reports_a_clean_double_run(tmp_path, legacy_tree):
    destination = tmp_path / "qdata"
    migrate_legacy(legacy_tree, destination)
    report = compare_legacy(
        legacy_root=legacy_tree, qdata_root=destination, datasets=["stock_daily"]
    )
    assert report.matched, report.summary()
    diff = report.diffs[0]
    assert diff.legacy_rows == diff.qdata_rows == 4
    assert not diff.field_mismatches


def test_compare_names_the_field_and_the_row_that_differ():
    legacy = daily_frame("2025-01-02")
    current = daily_frame("2025-01-02")
    current.loc[0, "close"] = current.loc[0, "close"] + 1.0
    diff = compare_frames(legacy, current, ("symbol", "date", "adjust"), tolerance=1e-9)
    assert diff.field_mismatches == {"close": 1}
    assert diff.sample[0]["field"] == "close"
    assert not diff.matched


def test_compare_counts_rows_present_on_only_one_side():
    legacy = daily_frame("2025-01-02", symbols=("000001", "600000"))
    current = daily_frame("2025-01-02", symbols=("000001",))
    diff = compare_frames(legacy, current, ("symbol", "date", "adjust"), tolerance=1e-9)
    assert diff.only_in_legacy == 1 and diff.only_in_qdata == 0


def test_read_legacy_finds_the_dataset_tree(legacy_tree):
    frame = read_legacy(legacy_tree, "stock_daily")
    assert len(frame) == 4 and set(frame["date"].astype(str)) == {"2025-01-02", "2025-01-03"}


def test_migration_restores_partition_column_from_legacy_path(tmp_path):
    root = tmp_path / "legacy" / "market_data"
    target = root / "daily" / "stock_valuation" / "date=2025-01-02"
    target.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "pub_date": [None],
            "pe_ratio": [10.0],
        }
    ).to_parquet(target / "part-0.parquet", index=False)

    report = migrate_legacy(root, tmp_path / "qdata")

    assert report.datasets["stock_valuation"]["partitions"] == 1
    result = open_client(tmp_path / "qdata").query(
        DataQuery(
            "stock_valuation",
            columns=("symbol", "date", "pub_date", "pe_ratio"),
            all_revisions=True,
        )
    )
    assert result.data["date"].astype(str).tolist() == ["2025-01-02"]
    assert result.data["pub_date"].astype(str).tolist() == ["2025-01-02"]


def test_migration_keeps_canonical_none_adjusted_rows(tmp_path):
    root = tmp_path / "legacy" / "market_data"
    target = root / "daily" / "stock_daily" / "date=2025-01-02"
    target.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "adjust": ["none", "qfq"],
            "close": [10.0, 11.0],
        }
    ).to_parquet(target / "part-0.parquet", index=False)

    migrate_legacy(root, tmp_path / "qdata")
    result = open_client(tmp_path / "qdata").query(
        DataQuery("stock_daily", columns=("symbol", "date", "adjust", "close"))
    )

    assert len(result.data) == 1
    assert result.data["adjust"].tolist() == ["none"]
    assert result.data["close"].tolist() == [10.0]
