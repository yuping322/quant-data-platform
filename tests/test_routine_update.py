"""Tests for scripts/routine_update.py, QDATA_ALLOWED_SOURCES, and workflow."""

from __future__ import annotations

import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "routine_update.py"
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "routine-data-update.yml"


def _load_routine_module():
    spec = importlib.util.spec_from_file_location("routine_update", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _write_sample_parquet(path: Path, n_rows: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(
        {
            "symbol": [f"00000{i}.SZ" for i in range(n_rows)],
            "close": [10.0 + i for i in range(n_rows)],
        }
    )
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, path, compression="zstd")


def test_configure_env_bridges_tushare_token_and_allowlist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    mod = _load_routine_module()
    monkeypatch.setenv("TUSHARE_TOKEN", "tok_test_123")
    monkeypatch.delenv("QDATA_TUSHARE_TOKEN", raising=False)
    monkeypatch.delenv("ANALYSIS_TUSHARE_TOKEN", raising=False)
    monkeypatch.delenv("QDATA_ALLOWED_SOURCES", raising=False)

    mod._configure_env(tmp_path, "tushare")
    import os

    assert os.environ["QDATA_TUSHARE_TOKEN"] == "tok_test_123"
    assert os.environ["ANALYSIS_TUSHARE_TOKEN"] == "tok_test_123"
    assert os.environ["QDATA_DEFAULT_DATA_SOURCE"] == "tushare"
    assert os.environ["QDATA_ALLOWED_SOURCES"] == "tushare"


def test_auto_data_source_respects_qdata_allowed_sources(
    monkeypatch: pytest.MonkeyPatch,
):
    """Pinning QDATA_ALLOWED_SOURCES=tushare must block eastmoney/akshare init."""
    monkeypatch.setenv("QDATA_ALLOWED_SOURCES", "tushare")
    from qdata.data.router import AutoDataSource

    ds = AutoDataSource()
    try:
        assert "eastmoney" not in ds._sources
        assert "akshare" not in ds._sources
        assert "baostock" not in ds._sources
        assert "storage" in ds._sources
        # All initialized sources must be strictly within {tushare, storage}
        assert set(ds._sources.keys()).issubset({"tushare", "storage"})
    finally:
        AutoDataSource._shutdown_call_pool()


def test_post_close_shanghai_date_logic():
    mod = _load_routine_module()
    # Tuesday 2026-12-22 11:00 UTC == 19:00 Asia/Shanghai (post-close)
    assert (
        mod._post_close_shanghai_date(
            datetime(2026, 12, 22, 11, 0, tzinfo=timezone.utc)
        )
        == "2026-12-22"
    )
    # Tuesday 2026-12-22 05:00 UTC == 13:00 Asia/Shanghai (mid-session -> None)
    assert (
        mod._post_close_shanghai_date(
            datetime(2026, 12, 22, 5, 0, tzinfo=timezone.utc)
        )
        is None
    )
    # Saturday 2026-12-26 11:00 UTC == 19:00 Asia/Shanghai (weekend -> None)
    assert (
        mod._post_close_shanghai_date(
            datetime(2026, 12, 26, 11, 0, tzinfo=timezone.utc)
        )
        is None
    )


def test_scan_and_refresh_manifest_preserves_metadata(tmp_path: Path):
    mod = _load_routine_module()
    md = tmp_path / "market_data"
    _write_sample_parquet(md / "daily" / "stock_daily" / "2026.parquet", 5)
    _write_sample_parquet(md / "meta" / "stock_list.parquet", 3)
    # Hidden/backup files should be excluded
    _write_sample_parquet(md / "_backup" / "ignored.parquet", 100)

    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "schema_version": "2.3.1",
                "version": "v2.4.0",
                "shard_redline_mb": 7.5,
                "generated_at": "2026-12-20T02:30:00Z",
                "summary": {
                    "total_tables": 1,
                    "total_files": 1,
                    "total_rows": 1,
                    "max_shard_mb": 0.1,
                    "compression": "zstd",
                },
            }
        ),
        encoding="utf-8",
    )

    res = mod.refresh_manifest(md, manifest, dry_run=False)
    assert res["total_tables"] == 2
    assert res["total_files"] == 2
    assert res["total_rows"] == 8

    saved = json.loads(manifest.read_text(encoding="utf-8"))
    assert saved["schema_version"] == "2.3.1"
    assert saved["version"] == "v2.4.0"
    assert saved["shard_redline_mb"] == 7.5
    assert saved["total_tables"] == 2
    assert saved["total_files"] == 2
    assert saved["total_rows"] == 8
    assert "updated_at_utc" in saved
    assert saved["generated_at"] == saved["updated_at_utc"]
    assert saved["summary"]["compression"] == "zstd"
    assert saved["summary"]["total_tables"] == 2
    assert saved["summary"]["total_files"] == 2
    assert saved["summary"]["total_rows"] == 8
    assert saved["summary"]["max_shard_mb"] == saved["max_shard_mb"]


def test_cli_dry_run_real_doctor_gate_healthy(tmp_path: Path):
    """End-to-end smoke test calling the real unmocked collect_report()."""
    mod = _load_routine_module()
    md = tmp_path / "market_data"
    md.mkdir()
    manifest = tmp_path / "manifest.json"
    report_out = tmp_path / "report.json"

    rc = mod.main(
        [
            "--mode",
            "daily",
            "--market-data-dir",
            str(md),
            "--manifest",
            str(manifest),
            "--dry-run",
            "--report-json",
            str(report_out),
        ]
    )
    assert rc == 0
    assert not manifest.exists()
    payload = json.loads(report_out.read_text(encoding="utf-8"))
    assert payload["fetch"]["status"] == "dry_run"
    assert payload["doctor"]["passed"] is True
    assert payload["doctor"]["critical"] == 0
    assert payload["doctor"]["parse_errors"] == 0


def test_doctor_gate_failure_returns_nonzero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    mod = _load_routine_module()
    md = tmp_path / "market_data"
    md.mkdir()
    manifest = tmp_path / "manifest.json"

    monkeypatch.setattr(
        mod,
        "run_doctor_gate",
        lambda _dir, max_lag_hours=48, fail_on_warning=False: {
            "passed": False,
            "verdict": "UNHEALTHY",
            "critical": 2,
            "warning": 0,
            "parse_errors": 0,
        },
    )

    rc = mod.main(
        [
            "--skip-fetch",
            "--market-data-dir",
            str(md),
            "--manifest",
            str(manifest),
        ]
    )
    assert rc == 2


def test_workflow_file_exists_and_contains_expected_triggers():
    assert WORKFLOW_PATH.exists()
    text = WORKFLOW_PATH.read_text(encoding="utf-8")
    assert 'cron: "17 11 * * 1-5"' in text
    assert 'cron: "17 2 * * 6"' in text
    assert "workflow_dispatch:" in text
    assert "QDATA_TUSHARE_TOKEN" in text
    assert "ANALYSIS_TUSHARE_TOKEN" in text
    assert "QDATA_ALLOWED_SOURCES: tushare" in text
    assert "RCLONE_CONF" in text
    assert "scripts/routine_update.py" in text


def test_workflow_yaml_structure_and_guards():
    import yaml

    doc = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    assert isinstance(doc, dict)
    # PyYAML 1.1 parses bare `on:` as boolean True.
    triggers = doc.get("on") or doc.get(True)
    assert isinstance(triggers, dict)
    crons = [entry["cron"] for entry in triggers["schedule"]]
    assert crons == ["17 11 * * 1-5", "17 2 * * 6"]

    # Job-level env must never reference `runner.*` (causes 0s parse failure on GitHub).
    job = doc["jobs"]["update-lake"]
    job_env = job.get("env", {})
    for key, value in job_env.items():
        assert "runner." not in str(value), f"job env {key} must not reference runner.*"

    steps = job["steps"]
    by_name = {step.get("name"): step for step in steps}

    # RCLONE_CONF must be passed via step env:, never interpolated in a heredoc.
    rclone_step = by_name["Install and configure rclone"]
    assert "RCLONE_CONF" in rclone_step.get("env", {})
    assert "${{ secrets.RCLONE_CONF }}" not in rclone_step.get("run", "")

    validate_step = by_name["Validate required secrets"]
    assert "RCLONE_CONF" in validate_step.get("env", {})
    assert "${{ secrets.RCLONE_CONF }}" not in validate_step.get("run", "")

    # Both pull and push must exclude rollback/backup folders.
    for step_name in (
        "Pull Google Drive data lake into runner workspace",
        "Push updated Parquet shards & manifest.json back to Google Drive",
    ):
        run_cmd = by_name[step_name]["run"]
        assert "_rollback*/**" in run_cmd
        assert "_backup*/**" in run_cmd

    # Failure alert step must exist with if: failure().
    failure_steps = [s for s in steps if str(s.get("if", "")).strip() == "failure()"]
    assert failure_steps, "expected a failure alert step with if: failure()"

    # Checkout must stay pinned to a release tag (never floating main).
    checkout_steps = [s for s in steps if s.get("uses") == "actions/checkout@v4"]
    assert len(checkout_steps) == 1
    pinned_ref = str(checkout_steps[0].get("with", {}).get("ref", ""))
    assert "ROUTINE_UPDATE_REF" in pinned_ref
    assert "routine-lake-r2" in pinned_ref
