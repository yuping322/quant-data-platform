from __future__ import annotations

import pandas as pd

from qdata.catalog import Catalog
from qdata.pipelines._snapshot import merge_with_current_snapshot
from qdata.storage import CanonicalStore


def _write_partition(root, dataset: str, partition_value: str, symbol: str) -> dict:
    catalog = Catalog(root)
    store = CanonicalStore(root)
    frame = pd.DataFrame({"symbol": [symbol], "date": ["2025-01-01"]})
    version = store.write_version(dataset, partition_value, frame)
    catalog.register_partition(
        version_id=version["version_id"], dataset=dataset, partition_value=partition_value,
        path=version["path"], checksum=version["checksum"],
        materialization_id=version["materialization_id"], contract_version="1.0.0",
    )
    return {
        "dataset": dataset, "partition_value": partition_value,
        "version_id": version["version_id"], "path": version["path"],
    }


def test_merge_keeps_other_pipelines_partitions_when_no_prior_snapshot(tmp_path):
    catalog = Catalog(tmp_path)
    new_partitions = [_write_partition(tmp_path, "stock_daily", "2025-01", "A")]
    merged = merge_with_current_snapshot(catalog, new_partitions)
    assert merged == new_partitions


def test_merge_unions_with_the_current_snapshot(tmp_path):
    catalog = Catalog(tmp_path)
    daily_partition = _write_partition(tmp_path, "stock_daily", "2025-01", "A")
    catalog.create_snapshot([daily_partition])

    fundamental_partition = _write_partition(tmp_path, "financial_income", "2025Q1", "A")
    merged = merge_with_current_snapshot(catalog, [fundamental_partition])

    datasets = {(p["dataset"], p["partition_value"]) for p in merged}
    assert ("stock_daily", "2025-01") in datasets  # kept from the prior snapshot
    assert ("financial_income", "2025Q1") in datasets  # the new one


def test_merge_lets_new_partitions_override_the_same_key(tmp_path):
    catalog = Catalog(tmp_path)
    old = _write_partition(tmp_path, "stock_daily", "2025-01", "A")
    catalog.create_snapshot([old])

    new = _write_partition(tmp_path, "stock_daily", "2025-01", "B")  # refreshed same partition
    merged = merge_with_current_snapshot(catalog, [new])

    assert len(merged) == 1
    assert merged[0]["version_id"] == new["version_id"]
