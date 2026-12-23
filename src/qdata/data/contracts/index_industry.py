"""IndexIndustryMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

TABLES = [
    TableDef(
        name="index_components",
        universe="indices",
        schema={
            "index_code": "string",
            "date": "date",
            "symbol": "string",
            "_source": "string",
        },
        primary_key=["index_code", "date", "symbol"],
        sync=(
            SyncSpec(
                plan="daily", stage=5, symbols="indices", start="2020-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        result_type="list",
        ttl_hours=720,
        storage_layer="snapshot",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="index_daily",
        universe="indices",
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
        },
        primary_key=["index_code", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=5, symbols="indices", start="2020-01-01", workers=2
            ),
        ),
        route_category="daily_ohlcv",
        custom_storage=True,
        session_cache_enabled=True,
        timeout=15.0,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="index_minute",
        universe="indices",
        schema={
            "index_code": "string",
            "date": "date",
            "time": "string",
            "open": "float64",
            "high": "float64",
            "low": "float64",
            "close": "float64",
            "volume": "float64",
            "amount": "float64",
            "avg_price": "float64",
            "freq": "string",
        },
        primary_key=["index_code", "date", "time", "freq"],
        route_category="daily_ohlcv",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="index_monthly",
        universe="indices",
        route_category="daily_ohlcv",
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
        },
        primary_key=["index_code", "date"],
        frequency="monthly",
        custom_storage=True,
        api_expose=False,
    ),
    TableDef(
        name="index_spot",
        universe="indices",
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
        },
        primary_key=["index_code", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=5, symbols="indices", start="2020-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=1,
        storage_layer="snapshot",
        frequency="none",
        priority="P2",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
    TableDef(
        name="index_weekly",
        universe="indices",
        route_category="daily_ohlcv",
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
        },
        primary_key=["index_code", "date"],
        frequency="weekly",
        custom_storage=True,
        api_expose=False,
    ),
    TableDef(
        name="index_weight",
        universe="indices",
        schema={
            "index_code": "string",
            "date": "date",
            "symbol": "string",
            "weight": "float64",
            "_source": "string",
        },
        primary_key=["index_code", "date", "symbol"],
        sync=(
            SyncSpec(
                plan="daily", stage=5, symbols="indices", start="2020-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=720,
        priority="P1",
        custom_storage=True,
    ),
    TableDef(
        name="industry",
        schema={
            "symbol": "string",
            "industry_l1": "string",
            "industry_l2": "string",
            "industry_l3": "string",
            "source": "string",
            "fetch_date": "date",
            "_source": "string",
        },
        primary_key=["symbol", "fetch_date"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=1, symbols="all", start="2018-01-01", workers=2
            ),
        ),
        route_category="industry",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        flatten_enabled=True,
        flatten_fields=["industry_l1", "industry_l2", "industry_l3"],
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
        provider_method="get_industry_classification",
    ),
    TableDef(
        name="industry_daily",
        schema={
            "industry_code": "string",
            "industry_name": "string",
            "date": "date",
            "open": "float64",
            "high": "float64",
            "low": "float64",
            "close": "float64",
            "volume": "float64",
            "amount": "float64",
            "change_pct": "float64",
            "_source": "string",
        },
        primary_key=["industry_code", "date"],
        sync=(
            SyncSpec(
                plan="event", stage=8, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="industry",
        custom_storage=True,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_industry_list",
        route_category="industry",
        result_type="list",
        skip_cache=False,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
]
