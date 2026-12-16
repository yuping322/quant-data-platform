"""End-to-end CLI subprocess tests & adversarial edge-case tests for qdata."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from qdata import DataQuery, open_client
from qdata.api.models import InvalidQueryError
from qdata.core.store.manager import StoreManager
from qdata.data_quality import recent_range
from qdata.migration.legacy import migrate_legacy
from qdata.schemas import TABLES


def _run_cli(*args: str, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    return subprocess.run(
        [sys.executable, "-B", "-m", "qdata", *args],
        capture_output=True,
        text=True,
        cwd=str(cwd) if cwd else None,
        env=env,
        check=False,
    )


def test_full_cli_lifecycle_migrate_status_query_verify_gc(tmp_path: Path):
    """Run every core qdata CLI command end-to-end on a coarse Drive-like market_data tree."""
    src = tmp_path / "coarse_market_data"
    root = tmp_path / "platform_root"

    sd_dir = src / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "date": ["2026-12-10", "2026-12-11"],
            "open": [10.0, 10.5],
            "high": [10.6, 11.0],
            "low": [9.9, 10.3],
            "close": [10.4, 10.8],
            "volume": [1000.0, 1200.0],
            "amount": [10400.0, 12960.0],
            "adjust": ["none", "none"],
        }
    ).to_parquet(sd_dir / "2026_Q4.parquet", index=False)
    # 0-byte corrupted cloud conflict copy MUST be skipped cleanly
    (sd_dir / "2026_Q4 (1).parquet").write_bytes(b"")

    # 1. datasets & describe
    r_ds = _run_cli("--root", str(root), "--json", "datasets")
    assert r_ds.returncode == 0, r_ds.stderr
    assert "stock_daily" in r_ds.stdout

    r_desc = _run_cli("--root", str(root), "--json", "describe", "stock_daily")
    assert r_desc.returncode == 0, r_desc.stderr
    assert "close" in r_desc.stdout

    # 2. migrate --dry-run
    r_dry = _run_cli("--root", str(root), "--json", "migrate", str(src), "--dry-run")
    assert r_dry.returncode == 0, r_dry.stderr
    dry_payload = json.loads(r_dry.stdout)
    assert dry_payload["datasets"]["stock_daily"]["files"] == 1

    # 3. real migrate
    r_mig = _run_cli("--root", str(root), "--json", "migrate", str(src))
    assert r_mig.returncode == 0, r_mig.stderr
    mig_payload = json.loads(r_mig.stdout)
    assert mig_payload["snapshot_id"]

    # 4. snapshots & status
    r_snaps = _run_cli("--root", str(root), "--json", "snapshots")
    assert r_snaps.returncode == 0, r_snaps.stderr
    assert mig_payload["snapshot_id"] in r_snaps.stdout

    r_stat = _run_cli("--root", str(root), "--json", "status", "stock_daily")
    assert r_stat.returncode == 0, r_stat.stderr

    # 5. query
    r_q = _run_cli(
        "--root", str(root), "--json", "query", "stock_daily",
        "--symbols", "000001.SZ", "--start", "2026-12-10", "--end", "2026-12-11",
    )
    assert r_q.returncode == 0, r_q.stderr
    assert "10.8" in r_q.stdout

    # 6. gc (dry/safe cleanup)
    r_gc = _run_cli("--root", str(root), "--json", "gc")
    assert r_gc.returncode == 0, r_gc.stderr


def test_adversarial_store_manager_coalesce_mixed_buckets_and_yyyymmdd(tmp_path: Path):
    """Coexistence of monthly 2025_11.parquet + quarterly 2026_Q4.parquet + 0-byte conflict + YYYYMMDD."""
    mkt = tmp_path / "market_data"
    tdir = mkt / "daily" / "daily_basic"
    tdir.mkdir(parents=True, exist_ok=True)

    pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": ["2025-11-15"], "turnover_rate": [1.5], "pe_ttm": [8.0]}
    ).to_parquet(tdir / "2025_11.parquet", index=False)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": ["2026-12-10"], "turnover_rate": [2.0], "pe_ttm": [9.0]}
    ).to_parquet(tdir / "2026_Q4.parquet", index=False)
    # 0-byte cloud conflict file
    (tdir / "2026_Q4 conflicted copy.parquet").write_bytes(b"")

    mgr = StoreManager(mkt, table_registry=TABLES)
    # Partial column update using YYYYMMDD format -> must preserve turnover_rate via column_coalesce
    mgr.upsert_write(
        "daily_basic",
        pd.DataFrame({"symbol": ["000001.SZ"], "date": ["2026-12-10"], "pe_ttm": [9.5]}),
        partition_value="20261210",
    )
    assert not (tdir / "2026.parquet").exists()
    assert not (tdir / "2025.parquet").exists()

    df_dec = mgr.read("daily_basic", partition_value="2026-12-10")
    assert len(df_dec) == 1
    assert float(df_dec["pe_ttm"].iloc[0]) == 9.5
    assert float(df_dec["turnover_rate"].iloc[0]) == 2.0

    # Reading 2025-11-15 must still hit 2025_11.parquet cleanly
    df_nov = mgr.read("daily_basic", partition_value="2025-11-15")
    assert len(df_nov) == 1
    assert float(df_nov["pe_ttm"].iloc[0]) == 8.0


def test_recent_range_scan_table_supports_coarse_layout(tmp_path: Path, monkeypatch):
    """data_quality.recent_range._scan_table must accurately scan coarse YYYY_Q4.parquet."""
    mkt = tmp_path / "market_data"
    sd_dir = mkt / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "600000.SH", "000001.SZ"],
            "date": ["2026-12-10", "2026-12-10", "2026-12-11"],
            "open": [10.0, 8.0, 10.2],
            "high": [10.5, 8.5, 10.6],
            "low": [9.9, 7.9, 10.0],
            "close": [10.2, 8.2, 10.5],
            "volume": [100.0, 200.0, 150.0],
            "amount": [1020.0, 1640.0, 1575.0],
            "adjust": ["none", "none", "none"],
        }
    ).to_parquet(sd_dir / "2026_Q4.parquet", index=False)
    (sd_dir / "2026_Q4 (1).parquet").write_bytes(b"corrupt")

    monkeypatch.setattr(recent_range, "MARKET_DATA_DIR", mkt)
    res = recent_range._scan_table(
        "stock_daily", "2026-12-10", "2026-12-11", ["2026-12-10", "2026-12-11"]
    )
    assert res["rows"] == 3
    assert res["partitions"] == 2
    assert res["missing_dates"] == []
    assert res["null_primary_key"] == 0
    assert res["duplicate_primary_key"] == 0
    assert res["negative_numeric_values"] == 0
    assert res["structurally_usable"] is True


def test_pit_financial_income_requires_knowledge_time(tmp_path: Path):
    """PIT dataset without knowledge_time must raise InvalidQueryError; with knowledge_time returns PIT row."""
    src = tmp_path / "coarse_fin"
    dst = tmp_path / "pit_root"
    fi_dir = src / "quarterly" / "financial_income"
    fi_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "report_date": ["2026-06-30"],
            "report_type": ["quarterly"],
            "pub_date": ["2026-08-20"],
            "revenue": [1000.0],
            "net_profit": [200.0],
        }
    ).to_parquet(fi_dir / "2026.parquet", index=False)

    report = migrate_legacy(src, dst, publish=True, dry_run=False)
    assert report.snapshot_id is not None

    client = open_client(dst)
    with pytest.raises(InvalidQueryError):
        client.query(DataQuery(dataset="financial_income", instruments=("000001.SZ",)))

    # Before pub_date -> 0 rows; after pub_date -> 1 row
    before = client.query(
        DataQuery(
            dataset="financial_income",
            instruments=("000001.SZ",),
            knowledge_time="2026-08-01T18:00:00+08:00",
        )
    ).to_pandas()
    assert len(before) == 0

    after = client.query(
        DataQuery(
            dataset="financial_income",
            instruments=("000001.SZ",),
            knowledge_time="2026-08-25T18:00:00+08:00",
        )
    ).to_pandas()
    assert len(after) == 1
    assert float(after["net_profit"].iloc[0]) == 200.0


def test_pit_tz_aware_and_multi_revision_supersede(tmp_path: Path):
    """PIT as_of must handle tz-aware (+08:00 / Z), tz-naive, and multi-revision restatements."""
    src = tmp_path / "coarse_fin_rev"
    dst = tmp_path / "pit_rev_root"
    fi_dir = src / "quarterly" / "financial_income"
    fi_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "report_date": ["2026-06-30", "2026-06-30"],
            "report_type": ["quarterly", "quarterly"],
            "pub_date": ["2026-08-20", "2026-10-15"],
            "revenue": [1000.0, 950.0],
            "net_profit": [200.0, 180.0],
        }
    ).to_parquet(fi_dir / "2026.parquet", index=False)

    report = migrate_legacy(src, dst, publish=True, dry_run=False)
    assert report.snapshot_id is not None

    client = open_client(dst)
    # Between original and restatement (tz-aware UTC)
    mid = client.query(
        DataQuery(
            dataset="financial_income",
            instruments=("000001.SZ",),
            knowledge_time="2026-09-01T00:00:00Z",
        )
    ).to_pandas()
    assert len(mid) == 1
    assert float(mid["net_profit"].iloc[0]) == 200.0

    # After restatement (tz-aware +08:00) -> only restated row
    late = client.query(
        DataQuery(
            dataset="financial_income",
            instruments=("000001.SZ",),
            knowledge_time="2026-11-01T18:00:00+08:00",
        )
    ).to_pandas()
    assert len(late) == 1
    assert float(late["net_profit"].iloc[0]) == 180.0

    # Tz-naive also works
    naive = client.query(
        DataQuery(
            dataset="financial_income",
            instruments=("000001.SZ",),
            knowledge_time="2026-11-01",
        )
    ).to_pandas()
    assert len(naive) == 1
    assert float(naive["net_profit"].iloc[0]) == 180.0


def test_scoring_rules_freshness_on_coarse_parquet(tmp_path: Path, monkeypatch):
    """data_quality.scoring_rules.score_freshness must detect dates inside coarse *.parquet files."""
    from qdata.core import config as cfg
    from qdata.data_quality import scoring_rules

    mkt = tmp_path / "mkt_score"
    sd = mkt / "daily" / "stock_daily"
    sd.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": ["2026-12-14"], "close": [10.5]}
    ).to_parquet(sd / "2026_Q4.parquet", index=False)
    (sd / "2026_Q4 (1).parquet").write_bytes(b"corrupt")

    monkeypatch.setattr(cfg, "MARKET_DATA_DIR", mkt)
    res = scoring_rules.score_freshness()
    assert "error" not in res
    assert res["score"] > 0
