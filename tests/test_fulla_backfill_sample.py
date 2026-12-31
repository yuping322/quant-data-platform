from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_backfill_sample as probe
from scripts import fulla_snapshot

DAY = date(2025, 12, 23)


def test_no_publication_or_cross_group_contamination(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(source / "meta/trading_calendar.parquet")
    files = fulla_snapshot.inventory(source)[1]
    doc = {"snapshot_id": "fixed", "metadata": {"fulla_files": files}}
    groups = probe.plan(["fund_nav", "etf_share_flow", "option_daily", "option_stats"], DAY, DAY, files)
    assert list(groups) == ["fund_nav", "etf_share_flow", "option_stats"]

    def run(root, client, *, tables, **kwargs):
        path = root / "market_data/meta/trading_calendar.parquet"
        assert fulla_snapshot.digest(path) == files["meta/trading_calendar.parquet"]
        if tables == ["fund_nav"]:
            path.write_bytes(b"broken")
            raise ValueError("private source error")
        audit = {"held": 0, "changed_fields": {}, "review_file": "private filename"}
        return {"publishable": True, "results": [{"table": tables[0], "status": "ok", "audit": audit}]}

    monkeypatch.setattr(probe.bf, "run_backfill", run)
    result = probe.replay(tmp_path, doc, groups, DAY, DAY, DAY, SimpleNamespace())
    assert not result["publishable"] and not result["groups"]["fund_nav"]["complete"]
    assert result["groups"]["option_stats"]["complete"] and result["groups"]["etf_share_flow"]["complete"]
    assert "private" not in str(result)
    assert result["groups"]["etf_share_flow"]["tables"][0]["held"] == 0
    assert fulla_snapshot.inventory(source)[1] == files
    assert not (tmp_path / "snapshots").exists()


def test_rejects_unbounded_or_invalid_history_samples():
    for name, stop in [("audit_opinion", DAY), ("fund_nav", date(2026, 1, 1))]:
        with pytest.raises(ValueError):
            probe.plan([name], DAY, stop, [])
    with pytest.raises(ValueError):
        probe.plan(["fund_nav"], DAY, DAY, ["../invalid.parquet"])


def test_sample_builds_and_reads_back_using_real_backfill(tmp_path):
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(source / "meta/trading_calendar.parquet")
    (source / "daily/stock_daily").mkdir(parents=True)
    pd.DataFrame({"date": [DAY], "symbol": "000001.SZ", "adjust": "none", "close": 1.2}).to_parquet(
        source / "daily/stock_daily/2025.parquet"
    )
    files = fulla_snapshot.inventory(source)[1]
    doc = {"snapshot_id": "fixed", "metadata": {"fulla_files": files}}
    groups = probe.plan(["daily_basic"], DAY, DAY, files)

    def pages(api, trade_date, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": trade_date,
                "turnover_rate": 1.0,
                "turnover_rate_f": 1.1,
                "circ_mv": 3.0,
                "pb": 1.0,
            }
        )

    result = probe.replay(tmp_path, doc, groups, DAY, DAY, DAY, SimpleNamespace(pages=pages))
    assert result["groups"]["daily_basic"]["complete"]
    assert not result["publishable"] and fulla_snapshot.inventory(source)[1] == files


def test_scoped_preview_is_distinct_from_complete_coverage(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(source / "meta/trading_calendar.parquet")
    files = fulla_snapshot.inventory(source)[1]
    doc = {"snapshot_id": "fixed", "metadata": {"fulla_files": files}}
    groups = probe.plan(["fund_nav"], DAY, DAY, files)

    def run(root, client, *, confirmed_only, **kwargs):
        assert confirmed_only
        return {
            "publishable": True,
            "results": [
                {
                    "table": "fund_nav",
                    "status": "ok",
                    "complete": False,
                    "nav_unpriced_held": 12,
                    "scope": "priced",
                    "review_file": "private",
                }
            ],
        }

    monkeypatch.setattr(probe.bf, "run_backfill", run)
    result = probe.replay(tmp_path, doc, groups, DAY, DAY, DAY, None, confirmed_only=True)
    assert not result["publishable"] and result["confirmed_only"]
    group = result["groups"]["fund_nav"]
    assert group["scope_accepted"] and not group["complete"]
    assert group["tables"][0]["nav_unpriced_held"] == 12 and "private" not in str(result)
    for names in ([], ["daily_basic"], ["fund_nav", "option_daily"], ["etf_share_flow"]):
        with pytest.raises(ValueError, match="Confirmed-only"):
            probe.bf.check_scope(names, True)


def test_workflows_default_to_full_coverage():
    from pathlib import Path

    import yaml

    for task in ("fulla-backfill", "fulla-baseline"):
        wf = yaml.safe_load(Path(f".github/workflows/{task}.yml").read_text())
        inputs = wf.get(True, wf.get("on"))["workflow_dispatch"]["inputs"]
        assert inputs["confirmed_only"]["default"] is False
        assert "inputs.confirmed_only" in str(wf["jobs"])
