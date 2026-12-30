"""Incomplete coarse ingests, portable evidence and civil time boundaries."""

from dataclasses import replace
from datetime import date, datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from kernel_fixtures import binding, daily_frame, publish_daily, service_with

from qdata.catalog import Catalog
from qdata.cli.main import EXIT_OK, build_parser, main
from qdata.contracts import DEFAULT_CONTRACTS, ContractRegistry
from qdata.ingestion import IngestionStatus, RawArtifactStore
from qdata.ingestion.service import normalize_response
from qdata.providers.merge import merge_sources
from qdata.providers.registry import default_bindings
from qdata.quality import contract_gate
from qdata.storage._parquet import write_atomic_parquet


@pytest.mark.parametrize("granularity", ["month", "year"])
@pytest.mark.parametrize("allow", [True, False])
def test_partial_bucket_and_all_days_provenance(tmp_path, granularity, allow):
    days = ["2025-01-02", "2025-01-04"]
    service = service_with(tmp_path, {"stock_daily::fixture.daily": {day: daily_frame(day) for day in days}})
    contract = DEFAULT_CONTRACTS.get("stock_daily")
    service.contracts = ContractRegistry(
        [
            replace(
                contract,
                quality_policy=replace(contract.quality_policy, publish_on_partial=allow),
            )
        ]
    )
    plan = service.plan(["stock_daily"], start=days[0], end=days[1], partition_granularity=granularity)
    receipt = service.run(plan)
    assert receipt.status is IngestionStatus.PARTIAL
    assert "2025-01-03" in receipt.summary()["partial"][0]["error"]
    assert bool(receipt.snapshot_id) == allow
    if allow:
        path = tmp_path / receipt.outcomes[0].path / "field_state.parquet"
        assert set(pq.ParquetFile(path).read().to_pandas().date) == set(days)


def test_increment_retains_old_provenance(tmp_path):
    days = ["2025-01-02", "2025-01-03"]
    service = service_with(tmp_path, {"stock_daily::fixture.daily": {day: daily_frame(day) for day in days}})
    for day in days:
        plan = service.plan(["stock_daily"], start=day, end=day, partition_granularity="year")
        outcome = service.run(plan).outcomes[0]
        assert outcome.status == IngestionStatus.SUCCEEDED
    path = tmp_path / outcome.path / "field_state.parquet"
    assert set(pq.ParquetFile(path).read().to_pandas().date) == set(days)


def test_nullable_key_must_still_be_present_and_unique(tmp_path):
    day = "2025-01-02"
    data = pd.DataFrame({"symbol": ["A"], "ex_date": [None], "cash_dividend": [1.5]})
    service = service_with(tmp_path, {"dividend::fixture.dividend": {day: data}})
    receipt = service.run(service.plan(["dividend"], start=day, end=day))
    assert receipt.status == IngestionStatus.SUCCEEDED
    keys = ("symbol", "ex_date")
    for bad in (data.drop(columns="ex_date"), pd.concat([data, data]), data.assign(symbol=None)):
        assert not contract_gate(bad, required=keys, primary_key=keys, nullable_pk_cols=("ex_date",)).passed


def test_civil_day_and_intraday_identity(tmp_path):
    raw = pd.DataFrame({"date": [20250101, "2025-01-01T17:00Z", date(2025, 1, 3)]})
    basis = binding("stock_daily", "fixture.daily")
    result = normalize_response(raw, basis, DEFAULT_CONTRACTS.get("stock_daily"))
    assert result.date.tolist() == ["2025-01-01", "2025-01-02", "2025-01-03"]
    quotes = pd.DataFrame({"t": pd.to_datetime(["2025-01-01T16:01Z", "2025-01-01T16:02Z"]), "x": [1, 2]})
    merged = merge_sources([(basis, quotes)], ("t",))
    assert len(merged.data) == 2 and not merged.duplicates
    quotes["date"] = quotes.t
    path = write_atomic_parquet(quotes, tmp_path / "quotes.parquet", {"t": "timestamp", "date": "date"})
    table = pq.read_table(path)
    assert table.field("t").type == pa.timestamp("ns")
    assert table.column("t")[0].as_py() == datetime(2025, 1, 2, 0, 1)
    assert table.column("date")[0].as_py() == date(2025, 1, 2)


def test_gc_preserves_disputed_artifacts_and_escapes_paths(tmp_path):
    raw = RawArtifactStore(tmp_path)
    manifest = raw.capture(source_id="test:source", dataset="d", request_id="r:1/2", attempt_id="a:1")
    assert ":" not in manifest["path"] and "r%3A1%2F2" in manifest["path"]
    catalog = Catalog(tmp_path)
    catalog.register_raw_artifact(manifest)
    with catalog.write() as con:
        con.execute("UPDATE raw_artifacts SET disputed=TRUE")
    assert not raw.gc(catalog=catalog, now=datetime(2099, 1, 1, tzinfo=timezone.utc))
    assert (tmp_path / manifest["path"]).exists()


def test_cli_defaults_and_valid_empty(tmp_path):
    parser = build_parser()
    assert parser.parse_args(["ingest", "stock_daily"]).granularity is None
    args = [
        "export-etf-bundle",
        "update",
        "--previous",
        "a",
        "--output-root",
        "b",
        "--target-date",
        "2025-01-02",
    ]
    assert not parser.parse_args(args).skip_nav
    assert parser.parse_args([*args, "--skip-nav"]).skip_nav
    publish_daily(tmp_path)
    assert (
        main(
            ["--root", str(tmp_path), "query", "stock_daily", "--start", "2025-01-04", "--end", "2025-01-04"]
        )
        == EXIT_OK
    )


def test_unit_conversion_and_unique_source():
    etf = [b for b in default_bindings() if b.dataset == "etf_hist"]
    assert len({(b.upstream, b.endpoint) for b in etf}) == len(etf)
    source = replace(binding("stock_daily", "test"), converters={"volume": "lots_to_shares"})
    converted = normalize_response(
        pd.DataFrame({"volume": [3]}), source, DEFAULT_CONTRACTS.get("stock_daily")
    )
    assert converted.volume.item() == 300


def test_mixed_python_dates_and_offsets_preserve_local_boundaries():
    from qdata.time_utils import parse_shanghai_series

    mixed = pd.Series(["2025-01-01T17:00Z", date(2025, 1, 3), "2025-01-03T18:12:00-05:00"])
    actual = parse_shanghai_series(mixed, errors="raise")
    assert actual.tolist() == [datetime(2025, 1, 2, 1), datetime(2025, 1, 3), datetime(2025, 1, 4, 7, 12)]
