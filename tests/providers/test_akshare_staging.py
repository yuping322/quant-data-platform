"""Unit tests for qdata.providers.akshare_staging and scripts/staging_snapshot_collector.py."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

from qdata.providers import akshare_staging as staging

_REPO_ROOT = Path(__file__).resolve().parents[2]
_CLI_PATH = _REPO_ROOT / "scripts" / "staging_snapshot_collector.py"
_ROUTINE_PATH = _REPO_ROOT / "scripts" / "routine_update.py"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


cli_mod = _load_module("staging_snapshot_collector_cli", _CLI_PATH)
routine_update = _load_module("routine_update_for_staging_test", _ROUTINE_PATH)


def test_default_task_counts_and_tiers() -> None:
    tasks = staging.build_default_tasks()
    core = [t for t in tasks if t.tier == "core"]
    cn_only = [t for t in tasks if t.tier == "cn_only"]
    assert len(core) == 12
    assert len(cn_only) == 7
    assert len({t.name for t in tasks}) == len(tasks)


def test_atomic_write_parquet_mixed_object_types_and_no_tmp(tmp_path: Path) -> None:
    df = pd.DataFrame(
        {
            "code": ["000001", "600519", None],
            "mixed": [1.5, "-", None],
            "val": [10.0, 20.0, 30.0],
        }
    )
    target = tmp_path / "demo" / "date=2026-12-25.parquet"
    staging.atomic_write_parquet(df, target)

    assert target.exists()
    assert not target.with_name(f".{target.name}.tmp").exists()
    back = pd.read_parquet(target)
    assert len(back) == 3
    assert list(back.columns) == ["code", "mixed", "val"]


def test_run_task_success_idempotent_and_force(tmp_path: Path) -> None:
    calls = {"n": 0}

    def fake_fetch(_: str) -> pd.DataFrame:
        calls["n"] += 1
        return pd.DataFrame({"代码": ["000001", "000002"], "涨跌幅": [10.0, 9.98]})

    task = staging.SnapshotTask(
        name="zt_pool_today",
        profile="post_close",
        tier="core",
        source_func="akshare.stock_zt_pool_em",
        fetcher=fake_fetch,
        min_rows=1,
    )

    r1 = staging.run_task(task, "2026-12-25", tmp_path, retries=1)
    assert r1["status"] == "ok"
    assert r1["rows"] == 2
    assert calls["n"] == 1

    saved = pd.read_parquet(tmp_path / "zt_pool_today" / "date=2026-12-25.parquet")
    for col in ("_trade_date", "_snapshot_ts", "_profile", "_source_func"):
        assert col in saved.columns
    assert saved["_trade_date"].iloc[0] == "2026-12-25"
    assert "+08:00" in saved["_snapshot_ts"].iloc[0]

    r2 = staging.run_task(task, "2026-12-25", tmp_path, force=False, retries=1)
    assert r2["status"] == "skipped_exists"
    assert calls["n"] == 1

    r3 = staging.run_task(task, "2026-12-25", tmp_path, force=True, retries=1)
    assert r3["status"] == "ok"
    assert calls["n"] == 2


def test_run_task_retry_and_failure_traceback(tmp_path: Path) -> None:
    attempts = {"n": 0}

    def flaky_fetch(_: str) -> pd.DataFrame:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise ConnectionError("transient disconnect")
        return pd.DataFrame({"代码": ["000001"]})

    task = staging.SnapshotTask(
        name="flaky_ds",
        profile="post_close",
        tier="core",
        source_func="mock.flaky",
        fetcher=flaky_fetch,
        min_rows=1,
    )
    res = staging.run_task(task, "2026-12-25", tmp_path, retries=2, retry_base_sleep=0.01)
    assert res["status"] == "ok"
    assert res["attempt"] == 2

    empty_task = staging.SnapshotTask(
        name="too_few",
        profile="post_close",
        tier="core",
        source_func="mock.empty",
        fetcher=lambda _: pd.DataFrame(),
        min_rows=5,
    )
    res_fail = staging.run_task(
        empty_task, "2026-12-25", tmp_path, retries=1, retry_base_sleep=0.01
    )
    assert res_fail["status"] == "failed"
    assert "min_rows=5" in res_fail["error"]
    assert "ValueError" in res_fail["traceback"]


def test_is_trading_day_and_market_data_isolation(tmp_path: Path) -> None:
    assert staging.is_trading_day("2026-12-25", tmp_path) is True
    assert staging.is_trading_day("2026-12-26", tmp_path) is False

    market_data = tmp_path / "market_data"
    (market_data / "daily" / "stock_daily").mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ"], "close": [10.0]}).to_parquet(
        market_data / "daily" / "stock_daily" / "2026.parquet", index=False
    )

    snap_root = tmp_path / "staging" / "snapshots"
    task = staging.SnapshotTask(
        name="zt_pool_today",
        profile="post_close",
        tier="core",
        source_func="mock.zt",
        fetcher=lambda _: pd.DataFrame({"代码": ["000001"]}),
        min_rows=1,
    )
    res = staging.run_task(task, "2026-12-25", snap_root, retries=1)
    manifest = staging.update_staging_manifest(snap_root, latest_results=[res])
    assert manifest["summary"]["total_tables"] == 1
    parsed = json.loads((snap_root / "_staging_manifest.json").read_text(encoding="utf-8"))
    assert parsed["tables"]["zt_pool_today"]["last_status"] == "ok"

    stats = routine_update.scan_lake_stats(market_data)
    assert stats["total_tables"] == 1
    assert stats["total_files"] == 1


def test_cli_list_and_dry_run(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli_mod.main(["--list-tasks"]) == 0
    out1 = capsys.readouterr().out
    assert "zt_pool_today" in out1
    assert "em_stock_comment" in out1

    rc2 = cli_mod.main(
        ["--profile", "post_close", "--tier", "core", "--dry-run", "--date", "2026-12-25"]
    )
    assert rc2 == 0
    out2 = capsys.readouterr().out
    assert "[DRY-RUN]" in out2
    assert "em_hot_rank" not in out2
