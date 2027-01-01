from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_backfill as bf
from scripts.fulla_coverage import read
from scripts.fulla_snapshot import build, verify

DAY = date(2025, 12, 12)
WINDOW = "@2025-12-12/2025-12-12"


def test_one_download_multiple_verified_snapshots_and_repeat(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "daily"
    folder.mkdir(parents=True)
    pd.DataFrame({"symbol": ["A"], "date": DAY, "adjust": "none", "close": 3.0}).to_parquet(
        folder / "stock_daily.parquet"
    )
    pd.DataFrame({"symbol": ["A"], "date": DAY, "turnover_rate": 0.1}).to_parquet(
        folder / "daily_basic.parquet"
    )
    pd.DataFrame({"symbol": ["A"], "date": DAY, "pe": 11.0}).to_parquet(folder / "stock_valuation.parquet")
    base = build(tmp_path, source, minimum=3)

    def run():
        return bf.run_series(
            tmp_path,
            SimpleNamespace(),
            f"history_metrics{WINDOW};compat_compact{WINDOW}",
            DAY,
            minimum_tables=3,
        )

    report = run()
    assert report["publishable"] and report["base_snapshot"] == base
    assert len(report["stages"]) == 2 and report["stages"][0]["snapshot"] != base
    assert report["replaced_tables"] == ["daily_basic", "stock_daily", "stock_valuation"]
    assert verify(tmp_path, source, minimum=3)["rows"] == 3
    assert read(source, "stock_valuation").pub_date.item() == DAY
    assert read(source, "stock_daily").turnover_rate.item() == 0.1
    assert run()["new_snapshot"] == report["new_snapshot"]


def test_held_window_stops_entire_series_before_publish(tmp_path, monkeypatch):
    sid = "snap_20251212190000_1123456789"
    (tmp_path / "snapshots").mkdir()
    (tmp_path / "snapshots/CURRENT").write_text(sid)

    def held(root, client, **kwargs):
        assert kwargs["tables"] == ["option_stats"]
        return {
            "base_snapshot": sid,
            "new_snapshot": sid,
            "results": [],
            "start_year": 2025,
            "end_year": 2025,
            "observed": str(DAY),
            "publishable": False,
            "checkpoint_hits": 0,
            "reference_sessions": 1,
            "replaced_tables": [],
            "replaced_files": [],
            "appended_table_paths": [],
            "replaced_table_paths": [],
        }

    monkeypatch.setattr(bf, "run_backfill", held)
    report = bf.run_series(tmp_path, None, f"option_stats{WINDOW};option_stats_rebuild{WINDOW}", DAY)
    assert not report["publishable"] and len(report["stages"]) == 1


@pytest.mark.parametrize(
    "selection",
    [
        f"all{WINDOW};money_flow{WINDOW}",
        f"stock_suspend{WINDOW};stock_suspend{WINDOW}",
        f"option_stats,option_stats_rebuild{WINDOW};compat_compact{WINDOW}",
        f"daily_basic{WINDOW};history_metrics{WINDOW}",
        f"money_flow{WINDOW};history_metrics@2025-01-01/2027-01-01",
    ],
)
def test_all_windows_prevalidated_before_fetch(tmp_path, selection):
    with pytest.raises(ValueError):
        bf.run_series(tmp_path, None, selection, DAY)


@pytest.mark.parametrize(
    "override",
    [
        {},
        {"START_YEAR": "2021"},
        {"END_YEAR": "2026"},
        {"FULLA_END_DATE": "2026-12-31"},
        {"CONFIRMED_ONLY": "true"},
        {"OPTION_RANGES": "2025"},
        {"CHECKPOINT": "sample"},
    ],
)
def test_group_options_are_checked_before_checkout_and_download(override):
    import subprocess
    from pathlib import Path

    import yaml

    path = Path(__file__).parents[1] / ".github/workflows/fulla-backfill.yml"
    steps = yaml.safe_load(path.read_text())["jobs"]["backfill"]["steps"]
    guard = next(s for s in steps if s.get("name", "").startswith("Validate grouped windows"))
    assert guard["if"] == "contains(inputs.tables, '@')"
    assert steps.index(guard) < next(i for i, s in enumerate(steps) if "uses" in s)
    env = {
        "START_YEAR": "2015",
        "END_YEAR": "",
        "FULLA_START_DATE": "",
        "FULLA_END_DATE": "",
        "OPTION_RANGES": "",
        "CHECKPOINT": "",
        "CHECKPOINT_COMMIT": "",
        "CHECKPOINT_PARTS": "",
        "REQUIRE_SH_SZ": "false",
        "CONFIRMED_ONLY": "false",
        "MAX_AUDIT_SYMBOLS": "0",
    }
    run = subprocess.run(["bash", "-c", guard["run"]], env={**env, **override}, capture_output=True)
    assert run.returncode == (2 if override else 0)
