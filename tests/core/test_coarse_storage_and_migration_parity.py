"""Parity regression tests for coarse storage, cloud-mount safety, and legacy migration."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from qdata.core.store.manager import StoreManager
from qdata.core.store.parquet import PartitionManager, is_valid_parquet_file
from qdata.data.session_cache import SessionDataSource
from qdata.migration.legacy import migrate_legacy
from qdata.schemas import TABLES


def test_is_valid_parquet_file_filters_tmp_and_cloud_conflicts(tmp_path: Path):
    good = tmp_path / "2026_Q4.parquet"
    tmp_f = tmp_path / "2026_Q4.parquet.tmp"
    dup1 = tmp_path / "2026_Q4 (1).parquet"
    conf = tmp_path / "2026_Q4 conflicted copy.parquet"
    for p in (good, tmp_f, dup1, conf):
        p.write_bytes(b"x")

    assert is_valid_parquet_file(good) is True
    assert is_valid_parquet_file(tmp_f) is False
    assert is_valid_parquet_file(dup1) is False
    assert is_valid_parquet_file(conf) is False


def test_sub_year_split_read_and_in_place_upsert_no_duplicates(tmp_path: Path):
    mkt = tmp_path / "market_data"
    tdir = mkt / "daily" / "daily_basic"
    tdir.mkdir(parents=True, exist_ok=True)

    df_init = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "600000.SH"],
            "date": ["2026-12-10", "2026-12-10"],
            "pe": [5.5, 6.2],
        }
    )
    (tdir / "2026_Q4.parquet").write_bytes(b"")
    df_init.to_parquet(tdir / "2026_Q4.parquet", index=False)
    # Plant a cloud conflict copy that must be ignored
    df_init.assign(pe=999.0).to_parquet(tdir / "2026_Q4 (1).parquet", index=False)

    mgr = StoreManager(mkt, table_registry=TABLES)
    got = mgr.read("daily_basic", partition_value="2026-12-10")
    assert len(got) == 2
    assert set(got["pe"].tolist()) == {5.5, 6.2}

    update_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-12-11"],
            "pe": [5.8],
        }
    )
    mgr.upsert_write("daily_basic", update_df, partition_value="2026-12-11")

    # Must update 2026_Q4.parquet in place and NOT create duplicate 2026.parquet
    assert not (tdir / "2026.parquet").exists()
    assert (tdir / "2026_Q4.parquet").exists()

    got_new = mgr.read("daily_basic", partition_value="2026-12-11")
    assert len(got_new) == 1
    assert float(got_new["pe"].iloc[0]) == 5.8


def test_external_mount_redirects_locks_and_audit_locally(tmp_path: Path, monkeypatch):
    ext_mount = tmp_path / "cloud_drive_mount" / "market_data"
    ext_mount.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("QDATA_MARKET_DATA_DIR", str(ext_mount))

    mgr = StoreManager(ext_mount, table_registry=TABLES)
    assert mgr._is_external_mount() is True
    assert ext_mount not in mgr._runtime_lock_base().parents
    assert ext_mount != mgr._runtime_lock_base()
    assert ext_mount not in mgr._runtime_audit_dir().parents


def test_session_cache_fast_daily_handles_missing_dir_and_coarse_files(tmp_path: Path):
    missing = tmp_path / "nonexistent_stock_daily"
    empty = SessionDataSource._pandas_read_daily_fast(
        missing, ["000001.SZ"], ["symbol", "date", "close"], "2026-12-01", "2026-12-31"
    )
    assert empty.empty

    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "600000.SH"],
            "date": ["2026-12-10", "2026-12-10"],
            "close": [10.5, 8.2],
        }
    ).to_parquet(sd_dir / "2026.parquet", index=False)

    got = SessionDataSource._pandas_read_daily_fast(
        sd_dir, ["000001.SZ"], ["symbol", "date", "close"], "2026-12-01", "2026-12-31"
    )
    assert len(got) == 1
    assert got["symbol"].iloc[0] == "000001.SZ"
    assert float(got["close"].iloc[0]) == 10.5


def test_migrate_legacy_dry_run_skips_cloud_conflicts_on_coarse_layout(tmp_path: Path):
    src = tmp_path / "legacy_coarse"
    dst = tmp_path / "qdata_root"
    tdir = src / "daily" / "stock_daily"
    tdir.mkdir(parents=True, exist_ok=True)

    df = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-12-10"],
            "open": [10.0],
            "high": [10.5],
            "low": [9.9],
            "close": [10.2],
            "volume": [1000.0],
            "amount": [10200.0],
            "adjust": ["none"],
        }
    )
    df.to_parquet(tdir / "2026_Q4.parquet", index=False)
    df.to_parquet(tdir / "2026_Q4 (1).parquet", index=False)
    df.to_parquet(tdir / "2026_Q4.parquet.tmp", index=False)

    report = migrate_legacy(src, dst, dry_run=True)
    assert report.datasets["stock_daily"]["files"] == 1
