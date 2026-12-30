import json
from datetime import date

import pandas as pd
import pytest

from qdata import DataQuery, open_client
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.contracts.overlay import RESTATABLE
from scripts.fulla_backfill import run_backfill
from scripts.fulla_baseline import inventory
from scripts.fulla_maintenance import run_maintenance
from scripts.fulla_manifest import refresh_manifest
from scripts.fulla_snapshot import build


def test_compact_preserves_base_and_deltas_and_is_idempotent(tmp_path):
    source = tmp_path / "market_data"
    info = source / "meta/stock_info"
    basic = source / "daily/daily_basic"
    info.mkdir(parents=True)
    basic.mkdir(parents=True)
    for i, day in enumerate((date(2025, 1, 2), date(2025, 1, 3))):
        meta = info / "extra_1.parquet" if i else info.with_suffix(".parquet")
        pd.DataFrame({"symbol": ["A"], "fetch_date": [day], "name": [str(i)]}).to_parquet(meta)
        key = "circulating_shares_10k" if i else "circulating_shares"
        pd.DataFrame({"symbol": ["A"], "date": [day], key: [i + 5.0]}).to_parquet(basic / f"p{i}.parquet")
    before = build(tmp_path, source, minimum=2)

    def run():
        return run_backfill(
            tmp_path,
            None,
            tables=["compat_compact"],
            start_year=2025,
            end_year=2025,
            observed=date(2025, 1, 4),
            minimum_tables=2,
        )

    result = run()
    assert result["publishable"] and before != result["new_snapshot"]
    assert not info.with_suffix(".parquet").exists()
    assert len(list(info.glob("*.parquet"))) == 2
    assert list(basic.glob("*.parquet")) == [basic / "2025.parquet"]
    for sid in (before, result["new_snapshot"]):
        values = open_client(tmp_path, snapshot=sid).query(
            DataQuery("daily_basic", columns=("circulating_shares_10k",), order_by=("date",))
        )
        assert values.data.iloc[:, 0].tolist() == [5, 6]
    assert result["new_snapshot"] == run()["new_snapshot"]


def test_compact_refuses_duplicate_keys(tmp_path):
    folder = tmp_path / "daily/daily_basic"
    folder.mkdir(parents=True)
    path = folder / "old.parquet"
    pd.DataFrame({"date": ["2025-01-02"] * 2, "symbol": ["A", "A"]}).to_parquet(path)
    with pytest.raises(ValueError, match="duplicate keys"):
        run_maintenance(tmp_path, "compat_compact", None, None)
    assert path.exists()


def test_manifest_replaces_stale_data_and_preserves_retry_state(tmp_path):
    source = tmp_path / "market_data"
    source.mkdir()
    pd.DataFrame({"date": ["2025-01-02"]}).to_parquet(source / "x.parquet")
    path = tmp_path / "manifest.json"
    obsolete = {"v1_snapshot_id": "old", "qa_audit": {}, "shard_redline_mb": 1}
    path.write_text(json.dumps(dict(obsolete, tables=["old"], routine={"retry": ["a"]})))
    refresh_manifest(source, path, snapshot_id="new")
    result = json.loads(path.read_text())
    assert not set(obsolete).intersection(result)
    assert result["routine"]["retry"] == ["a"] and result["tables"]["x"]["rows"] == 1
    assert result["v2_snapshot_id"] == "new"


def test_event_as_of_retains_different_announcements_and_fiscal_estimates(tmp_path):
    source = tmp_path / "market_data"
    for dataset, extra in (
        ("repurchase", {"announce_date": ["2025-01-01", "2025-01-02"], "status": ["A", "A"]}),
        ("analyst_forecast", {"report_date": ["2025-01-01"] * 2, "forecast_year": [2025, 2026]}),
    ):
        folder = source / "event" / dataset
        folder.mkdir(parents=True)
        pd.DataFrame(dict(extra, symbol="A")).to_parquet(folder / "test.parquet")
    client = open_client(tmp_path, snapshot=build(tmp_path, source, minimum=2))
    for dataset in ("repurchase", "analyst_forecast"):
        assert client.query(DataQuery(dataset, knowledge_time="2024-12-30")).data.empty
        assert len(client.query(DataQuery(dataset, knowledge_time="2025-01-02")).data) == 2


def test_single_priority_source_and_pit_policies():
    tables = inventory()["tables"]
    for contract in DEFAULT_CONTRACTS.list():
        assert contract.metadata["legacy_priority"] == tables[contract.name]["priority"]
        if contract.name in RESTATABLE:
            assert contract.time_semantics.pit_policy == "required"


def test_intraday_cannot_see_eod_valuation(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "daily/stock_valuation"
    folder.mkdir(parents=True)
    day = date(2025, 1, 2)
    pd.DataFrame({"symbol": ["A"], "date": [day], "pub_date": [day], "pb_ratio": [2.0]}).to_parquet(
        folder / "2025.parquet"
    )
    client = open_client(tmp_path, snapshot=build(tmp_path, source, minimum=1))
    for stamp, rows in [("2025-01-02T07:59Z", 0), ("2025-01-02T16:00:00", 1), (day, 1)]:
        result = client.query(DataQuery("stock_valuation", knowledge_time=stamp))
        assert len(result.data) == rows


def test_index_history_only_emits_source_observation_dates(tmp_path):
    from types import SimpleNamespace

    from scripts.fulla_coverage import read
    from scripts.fulla_supplement_history import backfill_supplements

    folder = tmp_path / "daily/index_weight"
    folder.mkdir(parents=True)
    day = date(2025, 1, 2)
    pd.DataFrame(
        {"date": [date(2024, 11, 30)], "index_code": "I", "symbol": "A", "weight": 100.0}
    ).to_parquet(folder / "old.parquet")

    def query(api, **params):
        assert api == "index_weight" and params["index_code"] == "I"
        return pd.DataFrame(
            {
                "trade_date": ["20250102"] * 2,
                "index_code": "I",
                "con_code": ["A", "B"],
                "weight": [60.0, 40.0],
            }
        )

    result = backfill_supplements(
        tmp_path,
        SimpleNamespace(call=query),
        day,
        date(2025, 1, 10),
        date(2025, 1, 15),
        ["index_components", "index_weight"],
    )
    assert [row["added_rows"] for row in result] == [2, 2]
    assert read(tmp_path, "index_components").date.tolist() == [day, day]


def test_retention_protects_every_historical_snapshot(tmp_path):
    from scripts.fulla_retention import assess

    files = {}
    active = ""
    for i in range(3):
        version = f"dataset=stock_daily/partition=2025/version=v_{i:024x}"
        files[version + "/_COMMITTED"] = 16
        files[version + "/data.parquet"] = 100
        if i < 2:
            active = f"snap_20261229000000_{i:010x}"
            doc = {"snapshot_id": active, "partitions": [{"path": "canonical/" + version}]}
            (tmp_path / (active + ".json")).write_text(json.dumps(doc))
    assert assess(tmp_path, active, files) == {
        "snapshots": 2,
        "active": 1,
        "protected_by_history": 1,
        "missing_historical_versions": 0,
        "unreferenced_for_review": 1,
        "unreferenced_bytes": 116,
    }


def test_audit_date_requires_unique_matching_source_filing(tmp_path):
    from types import SimpleNamespace

    from scripts.fulla_backfill import backfill_audit_opinion
    from scripts.fulla_coverage import read

    folder = tmp_path / "event/audit_opinion"
    folder.mkdir(parents=True)
    old = pd.DataFrame({"symbol": ["A"], "report_date": [date(2024, 12, 31)], "opinion_type": ["ok"]})
    old.to_parquet(folder / "2024.parquet")
    raw = pd.DataFrame(
        {"ts_code": "A", "end_date": "20241231", "audit_result": "ok", "ann_date": ["20250301", "20250302"]}
    )

    def run(rows):
        return backfill_audit_opinion(
            tmp_path,
            SimpleNamespace(pages=lambda *args, **kwargs: rows),
            start_year=2024,
            end_year=2024,
            observed=date(2025, 4, 1),
        )

    with pytest.raises(ValueError, match="nulls"):
        run(raw)
    assert run(raw.iloc[:1])["rows_after"] == 1
    assert read(tmp_path, "audit_opinion").announce_date.item() == date(2025, 3, 1)
