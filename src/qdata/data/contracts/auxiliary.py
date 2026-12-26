"""AuxiliaryMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

TABLES = [
    TableDef(
        name="ah_premium",
        schema={
            "symbol": "string",
            "date": "date",
            "a_price": "float64",
            "h_price": "float64",
            "exchange_rate": "float64",
            "premium_rate": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        route_category="auxiliary",
        concurrent_fetch=True,
    ),
    TableDef(
        name="margin_trading",
        schema={
            "symbol": "string",
            "date": "date",
            "margin_balance": "float64",
            "margin_buy": "float64",
            "margin_repay": "float64",
            "short_balance": "float64",
            "short_sell": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        route_category="auxiliary",
        concurrent_fetch=True,
        timeout=120.0,
        retry=RetrySpec(max_retries=3, backoff=2.0, backoff_factor=2.0),
    ),
    TableDef(
        name="share_structure",
        schema={
            "symbol": "string",
            "fetch_date": "date",
            "share_type": "string",
            "share_count": "float64",
            "share_ratio": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "fetch_date", "share_type"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=7, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        frequency="none",
        priority="P2",
    ),
    TableDef(
        name="stock_info",
        schema={
            "symbol": "string",
            "name": "string",
            "industry": "string",
            "list_date": "date",
            "delist_date": "date",
            "special_name": "string",
            "fetch_date": "date",
            "_source": "string",
        },
        primary_key=["symbol", "fetch_date"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="static", stage=1, symbols=None, start="2020-01-01", workers=1
            ),
        ),
        route_category="auxiliary",
        result_type="dict",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="trading_calendar",
        schema={
            "date": "date",
            "is_trading_day": "bool",
            "fetch_date": "date",
            "_source": "string",
        },
        primary_key=["date", "fetch_date"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="static", stage=1, symbols=None, start="2020-01-01", workers=1
            ),
        ),
        route_category="auxiliary",
        result_type="datetime_index",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
    TableDef(
        name="chip_distribution",
        provider_method="get_chip_distribution",
        api_expose=True,
        route_category="auxiliary",
        schema={
            "symbol": "string",
            "date": "date",
            "his_low": "float64",
            "his_high": "float64",
            "cost_5pct": "float64",
            "cost_15pct": "float64",
            "cost_50pct": "float64",
            "cost_85pct": "float64",
            "cost_95pct": "float64",
            "weight_avg": "float64",
            "winner_rate": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        partition_by="date",
        ttl_hours=0,
        storage_layer="daily",
        frequency="daily",
        custom_storage=True,
        universe="stocks",
    ),
    TableDef(
        name="broker_recommend",
        provider_method="get_broker_recommend",
        api_expose=True,
        route_category="auxiliary",
        schema={
            "month": "string",
            "date": "date",
            "broker": "string",
            "symbol": "string",
            "name": "string",
            "_source": "string",
        },
        primary_key=["month", "broker", "symbol"],
        partition_by="date",
        ttl_hours=0,
        storage_layer="daily",
        frequency="monthly",
        custom_storage=True,
        universe="stocks",
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_below_net_asset_stat",
        route_category="auxiliary",
        skip_cache=False,
    ),
    OperationDef(
        method="get_new_high_low_stat",
        route_category="auxiliary",
        skip_cache=False,
    ),
]
