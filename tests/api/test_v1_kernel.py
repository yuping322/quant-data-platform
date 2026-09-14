from __future__ import annotations

import pandas as pd
import pytest

from qdata.api import DataQuery, Filter, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.storage import CanonicalStore


def test_all_legacy_tables_have_contracts():
    assert len(DEFAULT_CONTRACTS) == 107
    assert all(c.primary_key and c.fields for c in DEFAULT_CONTRACTS.list())


def test_query_is_snapshot_bound_and_filters(tmp_path):
    catalog = Catalog(tmp_path)
    contract = DEFAULT_CONTRACTS.get("stock_daily")
    catalog.register_contract(contract)
    store = CanonicalStore(tmp_path)
    frame = pd.DataFrame({"symbol": ["A", "B"], "date": ["2025-01-01", "2025-01-01"], "close": [1.0, 2.0]})
    version = store.write_version("stock_daily", "2025-01-01", frame)
    catalog.register_partition(version_id=version["version_id"], dataset="stock_daily", partition_value="2025-01-01", path=version["path"], checksum=version["checksum"], materialization_id=version["materialization_id"], contract_version="1.0.0")
    sid = catalog.create_snapshot([{"dataset": "stock_daily", "partition_value": "2025-01-01", "version_id": version["version_id"], "path": version["path"]}])
    result = open_client(tmp_path).query(DataQuery("stock_daily", instruments=("B",), columns=("symbol", "close"), filters=(Filter("close", "gt", 1.5),)))
    assert result.status is ResultStatus.COMPLETE
    assert result.snapshot_id == sid
    assert result.data.iloc[0]["symbol"] == "B"


def test_no_snapshot_is_missing(tmp_path):
    result = open_client(tmp_path).query(DataQuery("stock_daily", columns=("symbol",)))
    assert result.status is ResultStatus.MISSING
    with pytest.raises(Exception):
        result.require_complete()


def test_panel_pivots_to_date_by_symbol(tmp_path):
    catalog = Catalog(tmp_path)
    contract = DEFAULT_CONTRACTS.get("stock_daily")
    catalog.register_contract(contract)
    store = CanonicalStore(tmp_path)
    frame = pd.DataFrame(
        {
            "symbol": ["A", "B", "A", "B"],
            "date": ["2025-01-01", "2025-01-01", "2025-01-02", "2025-01-02"],
            "close": [1.0, 2.0, 1.5, 2.5],
            "volume": [10.0, 20.0, 11.0, 21.0],
        }
    )
    version = store.write_version("stock_daily", "2025-01", frame)
    catalog.register_partition(
        version_id=version["version_id"], dataset="stock_daily", partition_value="2025-01",
        path=version["path"], checksum=version["checksum"],
        materialization_id=version["materialization_id"], contract_version="1.0.0",
    )
    catalog.create_snapshot(
        [{"dataset": "stock_daily", "partition_value": "2025-01",
          "version_id": version["version_id"], "path": version["path"]}]
    )
    panels = open_client(tmp_path).panel("stock_daily", ("close", "volume"))
    assert set(panels) == {"close", "volume"}
    close = panels["close"]
    assert close.index.name == "date"
    assert list(close.columns) == ["A", "B"]
    assert close.loc[pd.Timestamp("2025-01-02"), "B"] == 2.5


def test_panel_rejects_duplicate_primary_key(tmp_path):
    catalog = Catalog(tmp_path)
    catalog.register_contract(DEFAULT_CONTRACTS.get("stock_daily"))
    store = CanonicalStore(tmp_path)
    frame = pd.DataFrame(
        {"symbol": ["A", "A"], "date": ["2025-01-01", "2025-01-01"], "close": [1.0, 1.1]}
    )
    version = store.write_version("stock_daily", "2025-01", frame)
    catalog.register_partition(
        version_id=version["version_id"], dataset="stock_daily", partition_value="2025-01",
        path=version["path"], checksum=version["checksum"],
        materialization_id=version["materialization_id"], contract_version="1.0.0",
    )
    catalog.create_snapshot(
        [{"dataset": "stock_daily", "partition_value": "2025-01",
          "version_id": version["version_id"], "path": version["path"]}]
    )
    with pytest.raises(ValueError, match="duplicate"):
        open_client(tmp_path).panel("stock_daily", ("close",))
