"""Small offline source-to-snapshot examples shared by FC, SAA and MRE."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
from kernel_fixtures import calendar_frame, service_with

from qdata.api import DataQuery, Filter, ResultStatus, open_client
from qdata.ingestion import IngestionService
from qdata.providers import ProviderRegistry, TushareProvider, register_tushare_provider
from scripts import fulla_coverage, fulla_cycle, fulla_sessions, fulla_snapshot


def test_disclosure_replay_across_snapshots(tmp_path, monkeypatch):
    name = "financial_income"
    source = tmp_path / "market_data"
    a = pd.DataFrame(
        {
            "symbol": "A",
            "report_type": "1",
            "report_date": ["2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31", "2025-03-31"],
            "pub_date": ["2024-04-25", "2024-08-25", "2024-10-25", "2025-03-25", "2025-04-25"],
            "net_profit": [10, 30, 60, 100, 50],
        }
    )
    b = a.drop(index=2).assign(symbol="B", net_profit=[11, 31, 101, 51])
    parent = a.head(1).assign(report_type="6", net_profit=99)
    assert fulla_coverage.append(source, name, pd.concat([a, b, parent]), "fixture")["added"] == 10
    original = fulla_snapshot.build(tmp_path, source, minimum=1)

    # A has a unique late correction. Two B corrections with the same key disagree.
    def income_vip(ann_date):
        if ann_date != "20250501":
            return pd.DataFrame()
        return pd.DataFrame(
            {
                "ts_code": ["A", "B", "B"],
                "end_date": "20240331",
                "report_type": "1",
                "ann_date": ann_date,
                "f_ann_date": "20250502",
                "n_income": [12, 13, 14],
            }
        )

    monkeypatch.setattr(fulla_cycle, "WEEKLY_EXTRA_DATASETS", [name])
    provider = TushareProvider(pro_api=SimpleNamespace(income_vip=income_vip))
    report = fulla_cycle.weekly(source, date(2025, 5, 2), 2, provider)[name]
    assert report == {"appended": 1, "conflicting_rows_held": 2}
    revised = fulla_snapshot.build(tmp_path, source, minimum=1)
    assert revised != original
    assert fulla_snapshot.build(tmp_path, source, minimum=1) == revised

    def read(snapshot, when, *, all_revisions=False):
        result = open_client(tmp_path, snapshot=snapshot).query(
            DataQuery(
                name,
                columns=("symbol", "report_type", "report_date", "pub_date", "net_profit"),
                knowledge_time=when,
                order_by=("symbol", "report_type", "report_date", "pub_date"),
                all_revisions=all_revisions,
            )
        )
        assert result.status is ResultStatus.COMPLETE
        return result.data

    before = read(revised, "2025-05-01")
    pd.testing.assert_frame_equal(before, read(original, "2025-05-03"))
    assert before.net_profit.tolist() == [10, 30, 60, 100, 50, 99, 11, 31, 101, 51]
    after = read(revised, "2025-05-03")
    assert after.net_profit.tolist() == [12, 30, 60, 100, 50, 99, 11, 31, 101, 51]
    assert str(after.pub_date.iloc[0]) == "2025-05-02"
    assert len(read(revised, "2025-05-01", all_revisions=True)) == 10
    assert read(revised, "2025-05-03", all_revisions=True).net_profit.tolist() == [
        10,
        12,
        30,
        60,
        100,
        50,
        99,
        11,
        31,
        101,
        51,
    ]


def test_repurchase_conflict_is_not_an_empty_source(tmp_path):
    source = tmp_path / "market_data"
    data = pd.DataFrame(
        {
            "symbol": ["A", "A", "B"],
            "announce_date": "2025-01-02",
            "status": "A",
            "repurchase_amount": [10, 20, 30],
        }
    )
    report = fulla_coverage.append(source, "repurchase", data, "fixture")
    quarantine = tmp_path / report.pop("ambiguous_review_file")
    assert sorted(pd.read_parquet(quarantine).repurchase_amount) == [10, 20]
    assert report == {"state": "conflict", "held": 2, "added": 1}
    assert fulla_coverage.append(source, "repurchase", data, "fixture")["added"] == 0
    sid = fulla_snapshot.build(tmp_path, source, minimum=1)
    client = open_client(tmp_path, snapshot=sid)
    result = client.query(DataQuery("repurchase", columns=("symbol", "announce_date", "repurchase_amount")))
    assert result.data.symbol.tolist() == ["B"]
    assert result.data.repurchase_amount.tolist() == [30]
    # The FullA 'all' partition alone does not attest to event coverage.
    empty = client.query(DataQuery("repurchase", start="2025-01-03", end="2025-01-03"))
    assert empty.data.empty and empty.coverage.method == "unverified"


def test_repurchase_missing_dataset_and_non_daily_empty_range(tmp_path):
    day, later = "2025-01-02", "2025-01-03"
    data = pd.DataFrame({"symbol": ["A"], "announce_date": [day], "status": "A", "repurchase_amount": [10.0]})
    service = service_with(
        tmp_path,
        {
            "trading_calendar::fixture.calendar": {day: calendar_frame([day, later], fetch_date=day)},
            "repurchase::fixture.events": {day: data},
        },
    )
    first = service.run(service.plan(["trading_calendar"], start=day, end=day))
    second = service.run(service.plan(["repurchase"], start=day, end=day))
    assert first.snapshot_id and second.snapshot_id
    query = DataQuery("repurchase", start=day, end=day, filters=(Filter("symbol", "eq", "B"),))
    missing = open_client(tmp_path, snapshot=first.snapshot_id).query(query)
    assert missing.status is ResultStatus.MISSING
    assert missing.warnings[0].code == "DATASET_NOT_PUBLISHED"
    client = open_client(tmp_path, snapshot=second.snapshot_id)
    empty = client.query(query)
    assert empty.status is ResultStatus.EMPTY and empty.coverage.method == "unverified"
    assert empty.coverage.expected_partitions is None
    gap = client.query(DataQuery("repurchase", start=later, end=later))
    assert gap.status is ResultStatus.EMPTY and not gap.coverage.missing_partitions


def test_turnover_units_agree_across_producers(tmp_path):
    day = "2025-01-02"
    raw = pd.DataFrame(
        {
            "ts_code": ["A", "B", "C"],
            "trade_date": "20250102",
            "total_mv": 100,
            "circ_mv": 50,
            "total_share": 10,
            "float_share": 5,
            "turnover_rate": [0.5, 5.0, None],
            "turnover_rate_f": [8, 9, 10],
        }
    )
    name = "stock_valuation"
    registry = ProviderRegistry()
    bindings = register_tushare_provider(registry, pro_api=SimpleNamespace(daily_basic=lambda **_: raw))
    generic = tmp_path / "generic"
    service = IngestionService(generic, providers=registry)
    service.register_contracts()
    service.register_bindings(bindings)
    receipt = service.run(service.plan([name], start=day, end=day))
    assert receipt.published_partitions == 1

    fulla = tmp_path / "fulla"
    source = fulla / "market_data"
    frame = fulla_sessions.transform(name, raw, day, None).assign(date=day)
    assert fulla_coverage.append(source, name, frame, "tushare")["added"] == 3
    sid = fulla_snapshot.build(fulla, source, minimum=1)
    query = DataQuery(name, columns=("symbol", "turnover_ratio"), knowledge_time=day, order_by=("symbol",))
    ratios = open_client(generic, snapshot=receipt.snapshot_id).query(query).data.turnover_ratio
    actual = open_client(fulla, snapshot=sid).query(query).data.turnover_ratio
    pd.testing.assert_series_equal(actual, ratios)
    assert ratios.iloc[:2].tolist() == [0.005, 0.05]
    assert pd.isna(actual.iloc[2]) and pd.isna(ratios.iloc[2])
