"""周频/月频表"""

from __future__ import annotations

from .base import TABLES, CacheTable

STOCK_WEEKLY = CacheTable(
    name="stock_weekly",
    partition_by="date",
    ttl_hours=0,
    schema={
        "symbol": "string",
        "date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "turnover_rate": "float64",
        "adjust": "string",
        "_source": "string",
    }
,
    primary_key=["symbol", "date", "adjust"],
    storage_layer="daily",
    frequency="weekly",
    provider_method="get_stock_weekly",
    custom_storage=True,
    # 零消费者表，从 session_cache 移除。可由 stock_daily resample 获得
    session_cache_enabled=False,
    flatten_enabled=True,
    flatten_max_lag=120,
    flatten_fields=["close", "open", "high", "low", "volume", "amount"],
)

STOCK_MONTHLY = CacheTable(
    name="stock_monthly",
    partition_by="date",
    ttl_hours=0,
    schema={
        "symbol": "string",
        "date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "turnover_rate": "float64",
        "adjust": "string",
        "_source": "string",
    }
,
    primary_key=["symbol", "date", "adjust"],
    storage_layer="daily",
    frequency="monthly",
    provider_method="get_stock_monthly",
    custom_storage=True,
    session_cache_enabled=False,
    flatten_enabled=True,
    flatten_max_lag=60,
    flatten_fields=["close", "open", "high", "low", "volume", "amount"],
)

INDEX_WEEKLY = CacheTable(
    name="index_weekly",
    universe="indices",
    partition_by="date",
    ttl_hours=0,
    schema={
        "index_code": "string",
        "date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "_source": "string",
    }
,
    primary_key=["index_code", "date"],
    storage_layer="daily",
    frequency="weekly",
    provider_method="get_index_weekly",
    custom_storage=True,
    session_cache_enabled=False,
)

INDEX_MONTHLY = CacheTable(
    name="index_monthly",
    universe="indices",
    partition_by="date",
    ttl_hours=0,
    schema={
        "index_code": "string",
        "date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "_source": "string",
    }
,
    primary_key=["index_code", "date"],
    storage_layer="daily",
    frequency="monthly",
    provider_method="get_index_monthly",
    custom_storage=True,
    session_cache_enabled=False,
)

TABLES.register(STOCK_WEEKLY)
TABLES.register(STOCK_MONTHLY)
TABLES.register(INDEX_WEEKLY)
TABLES.register(INDEX_MONTHLY)
