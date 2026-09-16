"""Crash and corruption behaviour of the canonical store.

Every case here was a silent-data-loss path before: the store reported success,
the catalog pointed at the partition, and the reader returned fewer rows with
status COMPLETE and no warning.
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pytest

from kernel_fixtures import TRADING_DAYS, daily_frame, publish_daily

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.storage import COMMIT_MARKER, CanonicalStore, IncompleteVersionError


def _frame() -> pd.DataFrame:
    return pd.DataFrame({"symbol": ["A", "B"], "date": ["2025-01-02"] * 2, "close": [1.0, 2.0]})


def test_version_is_only_visible_once_fully_written(tmp_path):
    store = CanonicalStore(tmp_path)
    version = store.write_version("stock_daily", "2025-01-02", _frame())
    published = Path(version["path"])
    assert store.is_complete(published)
    assert (published / COMMIT_MARKER).exists()
    # The staging area is empty: the directory was renamed, not copied into.
    assert not list((tmp_path / "staging").glob("version-*"))


def test_crash_before_commit_marker_is_healed_by_a_retry(tmp_path):
    """The exact failure that poisoned a partition permanently."""
    store = CanonicalStore(tmp_path)
    version = store.write_version("stock_daily", "2025-01-02", _frame())
    published = Path(version["path"])

    # Simulate dying after the directory appeared but before the payload landed.
    (published / "data.parquet").unlink()
    (published / COMMIT_MARKER).unlink()
    assert published.exists() and not store.is_complete(published)

    retry = store.write_version("stock_daily", "2025-01-02", _frame())
    assert retry["version_id"] == version["version_id"]
    assert store.is_complete(retry["path"]), "a retry must repair a partial version, not skip it"
    assert pd.read_parquet(Path(retry["path"]) / "data.parquet").shape == (2, 3)


def test_materializer_refuses_to_register_an_incomplete_version(tmp_path):
    store = CanonicalStore(tmp_path)
    version = store.write_version("stock_daily", "2025-01-02", _frame())
    (Path(version["path"]) / COMMIT_MARKER).unlink()
    with pytest.raises(IncompleteVersionError):
        store.verify(version["path"])


def test_reader_reports_a_vanished_partition_instead_of_shrinking(tmp_path):
    publish_daily(tmp_path)
    catalog = Catalog(tmp_path, read_only=True)
    victim = catalog.snapshot_partitions(catalog.current_snapshot(), "stock_daily")[0]
    shutil.rmtree(victim["path"])

    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start=TRADING_DAYS[0], end=TRADING_DAYS[-1], columns=("symbol", "close"))
    )
    assert result.status is ResultStatus.PARTIAL
    codes = {w.code for w in result.warnings}
    assert "PARTITION_UNREADABLE" in codes
    assert len(result.data) == (len(TRADING_DAYS) - 1) * 2


def test_reader_reports_a_truncated_partition_file(tmp_path):
    publish_daily(tmp_path)
    catalog = Catalog(tmp_path, read_only=True)
    victim = catalog.snapshot_partitions(catalog.current_snapshot(), "stock_daily")[0]
    (Path(victim["path"]) / "data.parquet").write_bytes(b"not a parquet file")

    result = open_client(tmp_path).query(DataQuery("stock_daily", columns=("symbol",)))
    assert result.status is ResultStatus.PARTIAL
    assert "PARTITION_UNREADABLE" in {w.code for w in result.warnings}


def test_identical_content_reuses_the_published_version(tmp_path):
    store = CanonicalStore(tmp_path)
    first = store.write_version("stock_daily", "2025-01-02", _frame())
    marker = Path(first["path"]) / COMMIT_MARKER
    stamp = marker.stat().st_mtime_ns
    second = store.write_version("stock_daily", "2025-01-02", _frame())
    assert second["version_id"] == first["version_id"]
    assert marker.stat().st_mtime_ns == stamp, "a no-op retry must not rewrite the published version"


def test_row_and_column_order_do_not_change_the_version(tmp_path):
    store = CanonicalStore(tmp_path)
    ordered = store.write_version("stock_daily", "2025-01-02", _frame())
    shuffled = store.write_version(
        "stock_daily",
        "2025-01-02",
        _frame().iloc[::-1][["close", "date", "symbol"]].reset_index(drop=True),
    )
    assert shuffled["version_id"] == ordered["version_id"]


def test_staging_garbage_is_collectable(tmp_path):
    store = CanonicalStore(tmp_path)
    (store.staging / "version-abandoned").mkdir(parents=True)
    (store.staging / "version-abandoned" / "data.parquet").write_bytes(b"junk")
    removed = store.gc_staging()
    assert removed and not list(store.staging.glob("version-*"))


def test_read_only_store_refuses_to_write(tmp_path):
    store = CanonicalStore(tmp_path, read_only=True)
    with pytest.raises(PermissionError):
        store.write_version("stock_daily", "2025-01-02", _frame())


def test_read_only_catalog_refuses_to_write(tmp_path):
    publish_daily(tmp_path, days=TRADING_DAYS[:1], with_calendar=False)
    catalog = Catalog(tmp_path, read_only=True)
    with pytest.raises(PermissionError):
        catalog.record_run("nope", "RUNNING")
