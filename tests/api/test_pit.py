"""Point-in-time semantics.

The failure these lock down: a restated financial report came back twice for the
same primary key, and a PIT dataset answered happily with every revision mixed
together when no knowledge_time was given.
"""
from __future__ import annotations

import pandas as pd
import pytest
from kernel_fixtures import service_with

from qdata.api import DataQuery, InvalidQueryError, ResultStatus, open_client
from qdata.contracts import DEFAULT_CONTRACTS

ORIGINAL_PUB = "2025-04-20"
RESTATED_PUB = "2025-08-30"


def _restated_income() -> pd.DataFrame:
    """One period, disclosed once and then restated downward."""
    return pd.DataFrame(
        {
            "symbol": ["000001", "000001"],
            "report_date": ["2024-12-31", "2024-12-31"],
            "report_type": ["annual", "annual"],
            "pub_date": [ORIGINAL_PUB, RESTATED_PUB],
            "net_profit": [100.0, 90.0],
        }
    )


@pytest.fixture
def income_root(tmp_path):
    service = service_with(
        tmp_path, {"financial_income::fixture.income": {"2024-12-31": _restated_income()}}
    )
    receipt = service.run(
        service.plan(["financial_income"], start="2024-12-31", end="2024-12-31", mode="full")
    )
    assert receipt.published_partitions == 1
    return tmp_path


def test_contract_marks_financial_statements_as_pit(tmp_path):
    contract = DEFAULT_CONTRACTS.get("financial_income")
    assert contract.time_semantics.pit_policy == "required"
    assert contract.time_semantics.available_at_field == "pub_date"
    assert contract.time_semantics.business_time_field != "pub_date"


def test_knowledge_time_returns_one_row_per_business_key(income_root):
    result = open_client(income_root).query(
        DataQuery(
            "financial_income",
            columns=("symbol", "report_date", "pub_date", "net_profit"),
            knowledge_time="2025-12-31",
        )
    )
    assert len(result.data) == 1, "a restatement must supersede the original, not sit beside it"
    assert result.data.iloc[0]["net_profit"] == 90.0
    assert result.data.iloc[0]["pub_date"] == RESTATED_PUB


def test_knowledge_time_before_the_restatement_sees_the_original(income_root):
    result = open_client(income_root).query(
        DataQuery("financial_income", columns=("symbol", "net_profit"), knowledge_time="2025-05-01")
    )
    assert len(result.data) == 1
    assert result.data.iloc[0]["net_profit"] == 100.0


def test_knowledge_time_before_first_disclosure_sees_nothing(income_root):
    result = open_client(income_root).query(
        DataQuery("financial_income", columns=("symbol", "net_profit"), knowledge_time="2025-01-15")
    )
    assert result.data.empty
    assert result.status in (ResultStatus.EMPTY, ResultStatus.PARTIAL)


def test_pit_dataset_refuses_a_query_with_no_knowledge_time(income_root):
    with pytest.raises(InvalidQueryError, match="point-in-time"):
        open_client(income_root).query(DataQuery("financial_income", columns=("symbol",)))


def test_all_revisions_is_the_explicit_escape_hatch(income_root):
    result = open_client(income_root).query(
        DataQuery("financial_income", columns=("symbol", "net_profit"), all_revisions=True)
    )
    assert len(result.data) == 2, "opting in must return every revision"


def test_non_pit_dataset_rejects_knowledge_time(tmp_path):
    from kernel_fixtures import publish_daily

    publish_daily(tmp_path)
    with pytest.raises(InvalidQueryError, match="no point-in-time semantics"):
        open_client(tmp_path).query(DataQuery("stock_daily", knowledge_time="2025-01-03"))


def test_storage_key_carries_the_revision_axis():
    """A PIT dataset must be able to hold two revisions of one report."""
    contract = DEFAULT_CONTRACTS.get("financial_income")
    assert contract.business_key == ("symbol", "report_date", "report_type")
    assert contract.storage_key == ("symbol", "report_date", "report_type", "pub_date")
    # A dataset with no disclosure time keeps one key for both purposes.
    daily = DEFAULT_CONTRACTS.get("stock_daily")
    assert daily.storage_key == daily.business_key


def test_ingestion_refuses_a_pit_dataset_missing_its_disclosure_column(tmp_path):
    """Without pub_date the revisions collide, so this must fail before publishing."""
    incomplete = _restated_income().drop(columns=["pub_date"])
    service = service_with(
        tmp_path, {"financial_income::fixture.income": {"2024-12-31": incomplete}}
    )
    receipt = service.run(
        service.plan(["financial_income"], start="2024-12-31", end="2024-12-31", mode="full")
    )
    assert receipt.published_partitions == 0
    assert "pub_date" in (receipt.failed[0].error or "")


def test_pit_read_fails_loudly_on_a_legacy_partition_without_the_column(tmp_path):
    """Defence in depth for partitions written before the column existed."""
    from qdata.catalog import Catalog
    from qdata.storage import CanonicalStore

    catalog, store = Catalog(tmp_path), CanonicalStore(tmp_path)
    frame = _restated_income().drop(columns=["pub_date"]).drop_duplicates(
        ["symbol", "report_date", "report_type"]
    )
    version = store.write_version("financial_income", "2024-12-31", frame)
    catalog.register_partition(
        version_id=version["version_id"], dataset="financial_income",
        partition_value="2024-12-31", path=version["path"], checksum=version["checksum"],
        materialization_id=version["materialization_id"], contract_version="1.0.0",
    )
    catalog.create_snapshot(
        [{"dataset": "financial_income", "partition_value": "2024-12-31",
          "version_id": version["version_id"], "path": version["path"]}]
    )
    with pytest.raises(InvalidQueryError, match="pub_date"):
        open_client(tmp_path).query(
            DataQuery("financial_income", columns=("symbol",), knowledge_time="2025-12-31")
        )


def test_missing_business_filter_column_does_not_match(tmp_path):
    from qdata.api import Filter

    sparse = _restated_income().iloc[:1].drop(columns="net_profit")
    service = service_with(tmp_path, {"financial_income::fixture.income": {"2024-12-31": sparse}})
    plan = service.plan(["financial_income"], start="2024-12-31", end="2024-12-31", mode="full")
    receipt = service.run(plan)
    assert receipt.published_partitions == 1
    result = open_client(tmp_path).query(DataQuery(
        "financial_income", knowledge_time="2026-01-06", columns=("symbol",),
        filters=(Filter("net_profit", "gt", 100.),),
    ))
    assert result.data.empty
