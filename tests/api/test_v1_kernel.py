from __future__ import annotations

import pandas as pd
import pytest

from qdata.api import DataQuery, Filter, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.storage import CanonicalStore


def test_all_legacy_tables_have_contracts():
    assert len(DEFAULT_CONTRACTS) == 115
    assert all(c.primary_key and c.fields for c in DEFAULT_CONTRACTS.list())


def test_query_is_snapshot_bound_and_filters(tmp_path):
    catalog = Catalog(tmp_path)
    contract = DEFAULT_CONTRACTS.get("stock_daily")
    catalog.register_contract(contract)
    store = CanonicalStore(tmp_path)
    frame = pd.DataFrame({"symbol": ["A", "B"], "date": ["2025-01-01", "2025-01-01"], "close": [1.0, 2.0]})
    version = store.write_version("stock_daily", "2025-01-01", frame)
    catalog.register_partition(
        version_id=version["version_id"],
        dataset="stock_daily",
        partition_value="2025-01-01",
        path=version["path"],
        checksum=version["checksum"],
        materialization_id=version["materialization_id"],
        contract_version="1.0.0",
    )
    sid = catalog.create_snapshot(
        [
            {
                "dataset": "stock_daily",
                "partition_value": "2025-01-01",
                "version_id": version["version_id"],
                "path": version["path"],
            }
        ]
    )
    result = open_client(tmp_path).query(
        DataQuery(
            "stock_daily",
            instruments=("B",),
            columns=("symbol", "close"),
            filters=(Filter("close", "gt", 1.5),),
        )
    )
    assert result.status is ResultStatus.COMPLETE
    assert result.snapshot_id == sid
    assert result.data.iloc[0]["symbol"] == "B"


def test_no_snapshot_is_missing(tmp_path):
    from qdata.api.models import IncompleteDataError

    result = open_client(tmp_path).query(DataQuery("stock_daily", columns=("symbol",)))
    assert result.status is ResultStatus.MISSING
    with pytest.raises(IncompleteDataError):
        result.require_complete()
