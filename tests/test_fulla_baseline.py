from collections import Counter

import duckdb
import pandas as pd
import pytest
from test_fulla_demand import sample

from scripts import fulla_baseline as checks


def test_baseline(tmp_path):
    doc, _ = sample(tmp_path)
    report = checks.baseline(tmp_path)
    assert report["snapshot"] == doc["snapshot_id"]
    tables = report["tables"]
    assert Counter(t["priority"] for t in tables.values()) == {"P0": 33, "P1": 44, "P2": 38}
    assert tables["financial_income"]["disclosure"]["invalid_publication"] == 1
    assert not tables["stock_daily"]["panel"]["exceptions"]
    assert tables["daily_basic"]["state"] == "not_published"
    assert tables["etf_option_iv_surface"]["evidence"]["issues"] == ["not_published"]
    assert "daily_basic" in report["projects"]["short-alpha-admission"]["review"]["required"]
    assert {t["batch"] for t in tables.values()} == {f"H{i}" for i in range(9)}


def test_daily_keys(tmp_path):
    parts = {}
    tables = {}
    for name, values in [("stock_daily", ["A", "B"]), ("adj_factor", ["B", "B", "C"])]:
        (tmp_path / name).mkdir()
        pd.DataFrame({"symbol": values, "date": "20251231"}).to_parquet(tmp_path / name / "data.parquet")
        parts[name] = {"all": {"path": name}}
        tables[name] = {"fields": []}
    checks.inspect_keys({"tables": tables}, tmp_path, parts)
    assert tables["adj_factor"]["panel"]["exceptions"] == [["2025-12-31", 2, 2, 1, 1, 1]]
    pd.DataFrame({"symbol": ["A"], "date": ["oops"]}).to_parquet(tmp_path / "adj_factor" / "data.parquet")
    with duckdb.connect() as db, pytest.raises(ValueError, match="Invalid panel"):
        checks._panel(db, [str(tmp_path / "adj_factor" / "data.parquet")])


def test_consecutive_disclosure_views_drain_results(tmp_path):
    tables, parts = {}, {}
    for name in ("financial_income", "shareholder"):
        folder = tmp_path / name
        folder.mkdir()
        df = pd.DataFrame({"report_date": ["2025-12-31"] * 3, "pub_date": ["2025-01-01", None, "2026-01-01"]})
        df.to_parquet(folder / "data.parquet")
        tables[name] = {"fields": list(df), "partitions": {"all": {"absent": []}}}
        parts[name] = {"all": {"path": name}}
    checks.inspect_keys({"tables": tables}, tmp_path, parts)
    for item in tables.values():
        assert item["disclosure"] == {"invalid_report": 0, "invalid_publication": 1, "reversed": 1}


def test_option_sessions_check_calendar_and_independent_ratios(tmp_path):
    parts, tables = {}, {}
    data = {
        "stock_daily": {"date": [20201231, 20210104, 20210105, 20210106, 20210107], "symbol": "X"},
        "option_daily": {"date": [20210104, 20210105, 20210106, 20210106], "ts_code": "C", "volume": 3},
        "option_stats": {
            "date": [20210104, 20210105, 20210107],
            "underlying_code": "ETF",
            "total_volume": [3, 2, 1],
            "put_volume": [2, 1, 1],
            "call_volume": [1, 1, 0],
            "pcr_volume": [2.0, 0.1, None],
        },
    }
    for name, fields in data.items():
        (tmp_path / name).mkdir()
        pd.DataFrame(fields).to_parquet(tmp_path / name / "data.parquet")
        tables[name] = {"fields": list(fields)}
        parts[name] = {"all": {"path": name}}
    checks.inspect_keys({"tables": tables}, tmp_path, parts)
    report = tables["option_stats"]["option_days"]
    assert report["expected"] == 4
    assert report["bar_sessions"] == report["stat_sessions"] == 3
    assert report["missing_stats"] == report["invalid_bars"] == ["2021-01-06"]
    assert report["missing_bars"] == ["2021-01-07"]
    assert report["invalid_ratios"] == report["volume_mismatch"] == ["2021-01-05"]
    assert report["invalid_ratio_rows"] == 1


def test_disclosure_view_after_final_evidence_aggregate(tmp_path):
    name = "fina_indicator"
    folder = tmp_path / name
    folder.mkdir()
    frame = pd.DataFrame(
        {
            "report_date": ["20260930", "20260930"],
            "pub_date": ["20261030", "20260901"],
            "ap_turnover": [1.5, 2.0],
        }
    )
    frame.to_parquet(folder / "data.parquet")
    item = {"fields": list(frame), "partitions": {"all": {"absent": []}}}
    checks.inspect_keys({"tables": {name: item}}, tmp_path, {name: {"all": {"path": name}}})
    assert item["evidence"]["rows"] == 2
    assert item["disclosure"] == {"invalid_report": 0, "invalid_publication": 0, "reversed": 1}


def test_complete_coverage_audit_reserves_one_current_while_samples_stay_read_only():
    from pathlib import Path

    import yaml

    path = Path(__file__).parents[1] / ".github/workflows/fulla-baseline.yml"
    workflow = yaml.safe_load(path.read_text())
    assert workflow["concurrency"] == {
        "group": (
            "${{ (inputs.history_tables || inputs.sample_daily_basic) && "
            "'fulla-baseline' || 'routine-data-lake-update' }}"
        ),
        "queue": "max",
        "cancel-in-progress": False,
    }
    assert workflow["permissions"] == {"contents": "read"}
    assert 'rclone cat "$LAKE/snapshots/CURRENT" | cmp - "$root/snapshots/CURRENT"' in path.read_text()
