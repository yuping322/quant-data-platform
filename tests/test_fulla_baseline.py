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
