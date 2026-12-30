"""End-to-end tests for unified v2 scripts/routine_update.py and workflow."""

from __future__ import annotations

import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.api import DataQuery, ResultStatus, open_client

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "routine_update.py"
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "routine-data-update.yml"


def _load_routine_module():
    spec = importlib.util.spec_from_file_location("routine_update", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _write_sample_parquet(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, path, compression="zstd")


class _MockRoutinePro:
    def trade_cal(self, **kwargs):
        return pd.DataFrame({"cal_date": ["20261224", "20261225"], "is_open": [1, 1]})

    def daily(self, trade_date=None, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "600000.SH"],
                "trade_date": [trade_date, trade_date],
                "open": [10.0, 8.0],
                "high": [10.5, 8.4],
                "low": [9.8, 7.9],
                "close": [10.2, 8.2],
                "pre_close": [10.0, 8.0],
                "change": [0.2, 0.2],
                "pct_chg": [2.0, 2.5],
                "vol": [10_000.0, 20_000.0],
                "amount": [10_200.0, 16_400.0],
            }
        )


def test_post_close_shanghai_date_logic():
    mod = _load_routine_module()
    assert mod._post_close_shanghai_date(datetime(2026, 12, 22, 11, 0, tzinfo=timezone.utc)) == "2026-12-22"
    assert mod._post_close_shanghai_date(datetime(2026, 12, 22, 5, 0, tzinfo=timezone.utc)) is None
    assert mod._post_close_shanghai_date(datetime(2026, 12, 26, 11, 0, tzinfo=timezone.utc)) is None


def test_routine_update_dry_run(tmp_path: Path):
    mod = _load_routine_module()
    root = tmp_path / "lake"
    report_out = tmp_path / "report.json"
    rc = mod.main(
        [
            "--root", str(root),
            "--mode", "daily",
            "--date", "2026-12-25",
            "--dry-run",
            "--report-json", str(report_out),
        ]
    )
    assert rc == 0
    payload = json.loads(report_out.read_text(encoding="utf-8"))
    assert payload["fetch"]["status"] == "dry_run"
    assert not (root / "manifest.json").exists()


def test_routine_update_e2e_bootstrap_ingest_export_and_manifest_first_read(tmp_path: Path):
    mod = _load_routine_module()
    root = tmp_path / "Shared_Quant_Market_Data_FullA"
    md = root / "market_data"
    # Seed legacy 2026-12-24 shard to verify auto-bootstrap
    _write_sample_parquet(
        md / "daily" / "stock_daily" / "2026.parquet",
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "600000.SH"],
                "date": ["2026-12-24", "2026-12-24"],
                "open": [9.8, 7.8],
                "high": [10.1, 8.1],
                "low": [9.7, 7.7],
                "close": [10.0, 8.0],
                "volume": [900_000.0, 1_800_000.0],
                "amount": [9_000_000.0, 14_400_000.0],
                "adjust": ["none", "none"],
            }
        ),
    )

    report_out = tmp_path / "report.json"
    rc = mod.main(
        [
            "--root", str(root),
            "--market-data-dir", str(md),
            "--mode", "daily",
            "--source", "tushare",
            "--granularity", "year",
            "--date", "2026-12-25",
            "--table", "stock_daily",
            "--skip-doctor",
            "--report-json", str(report_out),
        ],
        pro_api=_MockRoutinePro(),
    )
    assert rc == 0
    report = json.loads(report_out.read_text(encoding="utf-8"))
    assert report["bootstrap"]["status"] == "bootstrapped"
    assert report["snapshot_id"]

    # Manifest records only the portable snapshot id
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    assert "v1_snapshot_id" not in manifest
    assert manifest["v2_snapshot_id"] == report["snapshot_id"]

    # Delete DuckDB and verify open_client() reads BOTH bootstrapped (12-24) and ingested (12-25) rows
    (root / "catalog" / "qdata.duckdb").unlink()
    res = open_client(root).query(
        DataQuery("stock_daily", start="2026-12-24", end="2026-12-25", columns=("symbol", "date", "close"))
    )
    assert res.status is ResultStatus.COMPLETE
    assert sorted(res.data["date"].astype(str).unique().tolist()) == ["2026-12-24", "2026-12-25"]

    # Projected market_data/ compatibility view also contains both days
    exported = pd.read_parquet(md / "daily" / "stock_daily" / "2026.parquet")
    assert len(exported) == 4


def test_workflow_uploads_current_pointer_after_canonical():
    wf = WORKFLOW_PATH.read_text(encoding="utf-8")
    idx_canonical = wf.index("rclone copy \"${LOCAL_LAKE_DIR}/canonical\"")
    idx_manifests = wf.index("--exclude \"CURRENT\"")
    idx_current = wf.index("rclone copyto \"${LOCAL_LAKE_DIR}/snapshots/CURRENT\"")
    assert idx_canonical < idx_manifests < idx_current
    assert "catalog/qdata.duckdb" not in wf or "Do NOT pull binary catalog/qdata.duckdb" in wf
