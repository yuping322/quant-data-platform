import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from scripts import fulla_coverage, fulla_cycle, fulla_snapshot, fulla_supplement, fulla_trial

STOCK = "daily/stock_daily/2024_01_03.parquet"
CAL = "meta/trading_calendar.parquet"


def sample(root):
    for key, data in (
        (STOCK, {"date": [date(2024, 1, 3)], "symbol": ["a"], "close": [11.0], "adjust": ["none"]}),
        (CAL, {"date": [date(2024, 1, 3)], "is_trading_day": [True]}),
    ):
        path = root / "market_data" / key
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(data).to_parquet(path, index=False)
    return {
        "snapshot_id": "example",
        "status": "COMMITTED",
        "metadata": {"fulla_files": fulla_snapshot.inventory(root / "market_data")[1]},
    }


@pytest.mark.parametrize("names", ["", " ", ",", "option_stats,", "stock_daily", "typo", "financial_income"])
def test_explicit_scope_must_be_nonempty_and_supported(names):
    with pytest.raises(ValueError):
        fulla_trial.parse_datasets(names)


def test_targeted_plan_includes_archived_parents_and_orders_live_dependencies():
    plan = fulla_supplement.trial_plan
    assert plan(["theme_stock", "concept_member"]) == ["concept_list", "concept_member", "theme_stock"]
    assert plan(["industry_news_sentiment"]) == ["stock_news", "industry", "industry_news_sentiment"]
    assert plan(["balance_detailed", "goodwill"]) == ["financial_balance", "balance_detailed", "goodwill"]
    assert plan(["institution_holdings"]) == ["fund_list", "fund_portfolio", "institution_holdings"]
    assert plan(["option_stats"]) == ["option_list", "option_daily", "option_stats"]
    scheduled = fulla_supplement.planned("weekly")
    assert set(fulla_supplement.TRIAL_PARENTS) <= set(scheduled)
    known = set(scheduled) | set(fulla_coverage.APIS) | set(fulla_coverage.WEEKLY_EXTRA_DATASETS)
    assert set(plan(scheduled)) <= known


def test_files_match_dependencies_and_keep_old_and_new_shards():
    calendar = "meta/trading_calendar/extra_123.parquet"
    old = "daily/stock_daily/2023_12_p1.parquet"
    old_index = "daily/index_daily/2020.parquet"
    history = "daily/stock_valuation/2023_12.parquet"
    other = "daily/stock_daily/2018_01.parquet"
    files = [STOCK, CAL, calendar, old, old_index, other, history, "meta/fund_list.parquet"]
    assert set(fulla_trial.sample_files(files, ["market_spot"])) == {STOCK, CAL, calendar, old, history}
    assert set(fulla_trial.sample_files(files, ["fund_portfolio"])) == {
        STOCK,
        CAL,
        calendar,
        "meta/fund_list.parquet",
    }
    with pytest.raises(ValueError, match="Invalid FullA"):
        fulla_trial.sample_files([*files, "../meta/fund_list.parquet"], ["fund_portfolio"])


def test_targeted_trial_end_to_end_only_requested_calls_and_temporary_snapshot(tmp_path, monkeypatch):
    manifest = sample(tmp_path)
    root = tmp_path / "market_data"
    (root / "meta/stock_info.parquet").write_bytes(b"unrelated broken shard")
    (tmp_path / "snapshots").mkdir()
    pointer = tmp_path / "snapshots/CURRENT"
    pointer.write_text("existing")
    calls = []

    def query(self, api, **kwargs):
        calls.append(api)
        if api == "ths_index":
            return pd.DataFrame({"ts_code": ["x"], "name": ["theme"]})
        if api == "ths_member":
            return pd.DataFrame({"ts_code": ["x"], "con_code": ["a"], "in_date": ["20230103"]})
        if api == "daily_basic":
            return pd.DataFrame({"trade_date": ["20240103"], "ts_code": ["a"], "turnover_rate": [2.0]})
        pytest.fail(f"unrelated API: {api}")

    monkeypatch.setattr(fulla_supplement.TushareProvider, "_call", query)
    monkeypatch.setattr(fulla_cycle, "weekly", lambda *_: pytest.fail("unrelated disclosure refresh"))
    names = fulla_trial.parse_datasets("theme_stock, daily_basic,theme_stock")
    fulla_trial.trial(tmp_path, datasets=names, manifest=manifest)
    assert sorted(calls) == ["daily_basic", "ths_index", "ths_member"]
    report = json.loads((tmp_path / "trial.json").read_text())
    assert report["requested"] == ["theme_stock", "daily_basic"]
    assert report["source_snapshot"] == "example"
    assert not report["weekly"] and not report["health"]["missing"]
    targets = {"theme_stock", "concept_member", "concept_list", "daily_basic"}
    assert set(report["coverage"]) == set(report["tables"]) == set(report["supplement"]) == targets
    assert report["tables"]["theme_stock"] == 1
    evidence = report["supplement"]["daily_basic"]["sample_fields"]
    assert "turnover_rate_f" in evidence["absent"]
    assert evidence["non_null"]["turnover_rate"] == 1
    assert pointer.read_text() == "existing" and not (tmp_path / "canonical").exists()
    assert not fulla_coverage.files_for(root, "daily_basic")


def test_targeted_sample_corruption_prevents_requests(tmp_path, monkeypatch):
    manifest = sample(tmp_path)
    (tmp_path / "market_data" / STOCK).write_bytes(b"wrong")
    monkeypatch.setattr(fulla_supplement, "update", lambda *_: pytest.fail("must check hashes first"))
    with pytest.raises(ValueError, match="checksum mismatch"):
        fulla_trial.trial(tmp_path, datasets=["daily_basic"], manifest=manifest)


def test_targeted_failure_still_writes_a_scoped_report(tmp_path, monkeypatch):
    sample(tmp_path)

    def unavailable(self, api, **kwargs):
        raise RuntimeError("没有访问权限 fake_secret")

    monkeypatch.setattr(fulla_supplement.TushareProvider, "_call", unavailable)
    with pytest.raises(SystemExit, match="daily_basic"):
        fulla_trial.trial(tmp_path, "monthly", ["daily_basic"])
    report = (tmp_path / "trial.json").read_text()
    assert "fake_secret" not in report
    assert json.loads(report)["health"]["retry"] == ["daily_basic"]


def test_workflow_defaults_to_full_and_binds_targeted_plan_to_current():
    path = Path(__file__).parents[1] / ".github/workflows/fulla-trial.yml"
    doc = yaml.safe_load(path.read_text())
    assert doc[True]["workflow_dispatch"]["inputs"]["datasets"]["default"] == "all"
    text = path.read_text()
    assert "snapshots/CURRENT" in text and "sample_files(" in text
    assert "--datasets=$DATASETS" in text and '--manifest "$RUNNER_TEMP/snapshot.json"' in text


def test_statement_view_uses_only_archived_parent_and_blocks_stale_sample(tmp_path, monkeypatch):
    sample(tmp_path)
    folder = tmp_path / "market_data/quarterly/financial_balance"
    folder.mkdir(parents=True)
    parent = pd.DataFrame(
        {
            "symbol": ["a"],
            "report_type": ["1"],
            "report_date": [date(2023, 9, 30)],
            "pub_date": [date(2023, 10, 11)],
            "total_assets": [100.0],
        }
    )
    parent.to_parquet(folder / "2023.parquet")
    monkeypatch.setattr(fulla_cycle, "weekly", lambda *_: pytest.fail("no live disclosures"))
    fulla_trial.trial(tmp_path, datasets=["balance_detailed"])
    report = json.loads((tmp_path / "trial.json").read_text())
    assert report["archived_inputs"] == ["financial_balance"]
    assert report["tables"] == {"financial_balance": 1, "balance_detailed": 1}
    parent.assign(pub_date=date(2023, 1, 3), report_date=date(2022, 12, 31)).to_parquet(
        folder / "2023.parquet"
    )
    with pytest.raises(SystemExit, match="financial_balance"):
        fulla_trial.trial(tmp_path, datasets=["balance_detailed"])
