from __future__ import annotations

from .base import TABLES, CacheTable

INDEX_COMPONENTS = CacheTable(
    name="index_components",
    universe="indices",
    partition_by="date",
    ttl_hours=720,
    schema={
        "index_code": "string",
        "date": "date",
        "symbol": "string",
        "_source": "string",
    }
,
    primary_key=["index_code", "date", "symbol"],
    storage_layer="snapshot",
    frequency="none",
    provider_method="get_index_components",
    custom_storage=True,
)

TABLES.register(INDEX_COMPONENTS)

INDEX_SPOT = CacheTable(
    name="index_spot",
    universe="indices",
    partition_by="date",
    ttl_hours=1,
    schema={
        "index_code": "string",
        "date": "date",
        "name": "string",
        "close": "float64",
        "change": "float64",
        "change_pct": "float64",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "pre_close": "float64",
        "volume": "float64",
        "amount": "float64",
        "_source": "string",
    }
,
    primary_key=["index_code", "date"],
    priority="P2",
    storage_layer="snapshot",
    frequency="none",
    provider_method="get_index_spot",
    custom_storage=True,
)

TABLES.register(INDEX_SPOT)
