"""End-to-end stress, concurrency, and chaos tests for qdata coarse storage & v1 migration."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

from qdata import DataQuery, open_client
from qdata.core.store.manager import StoreManager
from qdata.data.event_live import load_event_panel
from qdata.data.storage import StorageDataSource
from qdata.migration.legacy import migrate_legacy
from qdata.schemas import TABLES


def test_e2e_real_migrate_legacy_coarse_to_canonical_and_qfq_query(tmp_path: Path):
    """Full non-dry-run migrate_legacy -> open_client -> DataClient.query (none & qfq)."""
    src = tmp_path / "cloud_market_data"
    dst = tmp_path / "qdata_canonical_root"

    sd_dir = src / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True, exist_ok=True)
    sd_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ", "000001.SZ"],
            "date": ["2026-12-10", "2026-12-10", "2026-12-11", "2026-12-11"],
            "open": [10.0, 9.5, 20.0, 19.0],
            "high": [10.5, 9.9, 21.0, 20.0],
            "low": [9.8, 9.3, 19.5, 18.5],
            "close": [10.0, 9.6, 20.0, 19.2],
            "volume": [1000.0, 1000.0, 2000.0, 2000.0],
            "amount": [10000.0, 9600.0, 40000.0, 38400.0],
            "adjust": ["none", "qfq", "none", "qfq"],
        }
    )
    sd_df.to_parquet(sd_dir / "2026_Q4.parquet", index=False)
    sd_df.assign(close=999.0).to_parquet(sd_dir / "2026_Q4 (1).parquet", index=False)
    sd_df.assign(close=888.0).to_parquet(sd_dir / "2026_Q4.parquet.tmp", index=False)

    af_dir = src / "daily" / "adj_factor"
    af_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "date": ["2026-12-10", "2026-12-11"],
            "adj_factor": [1.0, 2.0],
        }
    ).to_parquet(af_dir / "2026.parquet", index=False)

    report = migrate_legacy(src, dst, publish=True, dry_run=False)
    assert report.snapshot_id is not None
    assert "stock_daily" in report.datasets
    assert "adj_factor" in report.datasets

    client = open_client(dst)
    res_none = client.query(
        DataQuery(
            dataset="stock_daily",
            instruments=("000001.SZ",),
            start="2026-12-10",
            end="2026-12-11",
            columns=("symbol", "date", "close"),
            adjustment="none",
        )
    )
    df_none = res_none.to_pandas().sort_values("date").reset_index(drop=True)
    assert df_none["close"].tolist() == [10.0, 20.0]

    res_qfq = client.query(
        DataQuery(
            dataset="stock_daily",
            instruments=("000001.SZ",),
            start="2026-12-10",
            end="2026-12-11",
            columns=("symbol", "date", "close"),
            adjustment="qfq",
        )
    )
    df_qfq = res_qfq.to_pandas().sort_values("date").reset_index(drop=True)
    assert abs(float(df_qfq["close"].iloc[0]) - 5.0) < 1e-6
    assert abs(float(df_qfq["close"].iloc[1]) - 20.0) < 1e-6


def test_storage_datasource_coarse_index_etf_and_event_panel(tmp_path: Path, monkeypatch):
    """StorageDataSource (index_daily, etf_hist) & load_event_panel read coarse parquet cleanly."""
    mkt = tmp_path / "market_data"

    idx_dir = mkt / "daily" / "index_daily"
    idx_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "index_code": ["000300.SH", "000300.SH"],
            "date": ["2026-12-10", "2026-12-11"],
            "open": [3900.0, 3920.0],
            "high": [3950.0, 3960.0],
            "low": [3890.0, 3910.0],
            "close": [3930.0, 3955.0],
            "volume": [1e8, 1.1e8],
            "amount": [2e11, 2.2e11],
        }
    ).to_parquet(idx_dir / "2026.parquet", index=False)
    pd.DataFrame({"index_code": ["000300.SH"], "date": ["2026-12-10"], "close": [1.0]}).to_parquet(
        idx_dir / "2026 (1).parquet", index=False
    )

    etf_dir = mkt / "daily" / "etf_hist"
    etf_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "etf_code": ["510300.SH", "510300.SH"],
            "date": ["2026-12-10", "2026-12-11"],
            "open": [4.0, 4.1],
            "high": [4.1, 4.2],
            "low": [3.95, 4.05],
            "close": [4.05, 4.15],
            "volume": [1e6, 1.2e6],
            "amount": [4e6, 5e6],
        }
    ).to_parquet(etf_dir / "2026.parquet", index=False)

    ds = StorageDataSource(base_dir=str(mkt))
    idx_df = ds.get_index_daily("000300.SH", start_date="2026-12-01", end_date="2026-12-31")
    assert len(idx_df) == 2
    assert float(idx_df["close"].iloc[-1]) == 3955.0

    etf_df = ds.get_etf_hist("510300.SH", start_date="2026-12-01", end_date="2026-12-31")
    assert len(etf_df) == 2
    assert float(etf_df["close"].iloc[-1]) == 4.15

    import qdata.data.event_live as ev_mod

    monkeypatch.setattr(ev_mod, "MARKET_DATA_DIR", mkt)
    ev_dir = mkt / "daily" / "dragon_tiger"
    ev_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "600000.SH"],
            "date": ["2026-12-10", "2026-12-11"],
            "net_buy": [100.0, -50.0],
        }
    ).to_parquet(ev_dir / "2026.parquet", index=False)
    ev_panel = load_event_panel("dragon_tiger", "2026-12-01", "2026-12-31", columns=["net_buy"])
    assert ev_panel is not None
    assert len(ev_panel) == 2
    assert {s.upper() for s in ev_panel["symbol"].tolist()} == {"000001.SZ", "600000.SH"}


def test_compact_table_roundtrip_and_subsequent_incremental_upsert(tmp_path: Path):
    """Legacy 5-day date=* partitions -> compact_table -> upsert day 6 -> 6 clean days."""
    mkt = tmp_path / "market_data"
    mgr = StoreManager(mkt, table_registry=TABLES)

    for day in range(1, 6):
        d = f"2026-12-0{day}"
        df = pd.DataFrame(
            {
                "symbol": ["000001.SZ", "600000.SH"],
                "date": [d, d],
                "pe": [5.0 + day * 0.1, 6.0 + day * 0.1],
            }
        )
        mgr.upsert_write("daily_basic", df, partition_value=d)

    stats = mgr.compact_table("daily_basic", remove_legacy=True)
    assert stats["after_files"] == 1 and stats["verified"] is True
    assert not list((mkt / "daily" / "daily_basic").glob("date=*"))
    assert (mkt / "daily" / "daily_basic" / "2026.parquet").exists()

    d6 = "2026-12-06"
    mgr.upsert_write(
        "daily_basic",
        pd.DataFrame({"symbol": ["000001.SZ", "600000.SH"], "date": [d6, d6], "pe": [5.6, 6.6]}),
        partition_value=d6,
    )
    all_parts = mgr._partition.list_all_partitions("daily_basic", "daily", "date")
    assert len(all_parts) == 6
    assert len(mgr.read("daily_basic")) == 12


def test_concurrent_upsert_on_external_mount_zero_mount_pollution(tmp_path: Path, monkeypatch):
    """8 concurrent threads writing to external QDATA_MARKET_DATA_DIR must not leak locks or corrupt files."""
    ext_mount = tmp_path / "gdrive_mount" / "market_data"
    tdir = ext_mount / "daily" / "daily_basic"
    tdir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": ["2026-12-01"], "pe": [5.0]}
    ).to_parquet(tdir / "2026_Q4.parquet", index=False)

    monkeypatch.setenv("QDATA_MARKET_DATA_DIR", str(ext_mount))

    def _worker(i: int):
        mgr = StoreManager(ext_mount, table_registry=TABLES)
        d = f"2026-12-{10 + (i % 4):02d}"
        df = pd.DataFrame(
            {"symbol": [f"00000{i}.SZ"], "date": [d], "pe": [10.0 + i]}
        )
        mgr.upsert_write("daily_basic", df, partition_value=d)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(_worker, i) for i in range(1, 9)]
        for f in futs:
            f.result()

    assert not (ext_mount / "_locks").exists()
    assert not (ext_mount.parent / "temp").exists()
    assert not (tdir / "2026.parquet").exists()

    final_df = StoreManager(ext_mount, table_registry=TABLES).read("daily_basic")
    assert len(final_df) == 9
