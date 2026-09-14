"""TradingEventMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

TABLES = [
    TableDef(
        name="block_deal_summary",
        schema={
            "date": "date",
            "index_close": "float64",
            "index_change_pct": "float64",
            "total_amount": "float64",
            "premium_amount": "float64",
            "premium_ratio": "float64",
            "discount_amount": "float64",
            "discount_ratio": "float64",
            "_source": "string",
        },
        primary_key=["date"],
        sync=(
            SyncSpec(
                plan="event", stage=4, symbols="all", start="2026-01-01", workers=1
            ),
        ),
        route_category="trading_events",
        storage_entity_col=None,
    ),
    TableDef(
        name="block_trade",
        schema={
            "date": "date",
            "symbol": "string",
            "name": "string",
            "price": "float64",
            "close": "float64",
            "change_pct": "float64",
            "volume": "float64",
            "amount": "float64",
            "amount_to_float_ratio": "float64",
            "trade_count": "int64",
            "premium_rate": "float64",
            "buyer_broker": "string",
            "seller_broker": "string",
            "rank": "int64",
            "_source": "string",
        },
        primary_key=["date", "symbol", "rank"],
        sync=(
            SyncSpec(
                plan="event", stage=4, symbols="all", start="2026-01-01", workers=1
            ),
        ),
        route_category="trading_events",
        provider_method="get_block_deal",
    ),
    TableDef(
        name="dragon_tiger",
        schema={
            "date": "date",
            "symbol": "string",
            "reason": "string",
            "buy_amount": "float64",
            "sell_amount": "float64",
            "net_amount": "float64",
            "rank": "int64",
            "_source": "string",
        },
        primary_key=["date", "symbol", "rank"],
        sync=(
            SyncSpec(
                plan="event", stage=6, symbols="all", start="2026-01-01", workers=2
            ),
        ),
        route_category="trading_events",
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
        provider_method="get_dragon_tiger_list",
    ),
    TableDef(
        name="dragon_tiger_detail",
        schema={
            "date": "date",
            "symbol": "string",
            "broker": "string",
            "buy_amount": "float64",
            "sell_amount": "float64",
            "net_amount": "float64",
            "type": "string",
            "_source": "string",
        },
        primary_key=["date", "symbol", "broker", "type"],
        sync=(
            SyncSpec(
                plan="event", stage=6, symbols="all", start="2026-01-01", workers=2
            ),
        ),
        route_category="trading_events",
        timeout=600.0,
        provider_method="get_dragon_tiger_summary",
    ),
    TableDef(
        name="limit_data",
        schema={
            "date": "date",
            "symbol": "string",
            "limit_type": "string",
            "limit_times": "int64",
            "first_time": "string",
            "last_time": "string",
            "open_times": "int64",
            "turnover_rate": "float64",
            "float_mkt_cap": "float64",
            "_source": "string",
        },
        primary_key=["date", "symbol", "limit_type"],
        route_category="trading_events",
        timeout=120.0,
        retry=RetrySpec(max_retries=1, backoff=1.0, backoff_factor=2.0),
        provider_method="get_limit_list",
        aliases=("get_limit_up_pool", "get_limit_down_pool"),
    ),
    TableDef(
        name="limit_down_pool",
        schema={
            "date": "date",
            "symbol": "string",
            "name": "string",
            "limit_time": "string",
            "limit_reason": "string",
            "turnover_rate": "float64",
            "_source": "string",
        },
        primary_key=["date", "symbol"],
        sync=(
            SyncSpec(
                plan="event", stage=1, symbols="all", start="2026-01-01", workers=1
            ),
        ),
        route_category="trading_events",
        custom_storage=True,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="limit_stats",
        schema={
            "date": "date",
            "limit_up_count": "int64",
            "limit_down_count": "int64",
            "break_upboard_count": "int64",
            "break_downboard_count": "int64",
            "_source": "string",
        },
        primary_key=["date"],
        route_category="trading_events",
        storage_entity_col=None,
    ),
    TableDef(
        name="limit_up_pool",
        schema={
            "date": "date",
            "symbol": "string",
            "name": "string",
            "limit_times": "int64",
            "first_limit_time": "string",
            "last_limit_time": "string",
            "open_times": "int64",
            "limit_reason": "string",
            "turnover_rate": "float64",
            "float_mkt_cap": "float64",
            "pool_type": "string",
            "_source": "string",
        },
        primary_key=["date", "symbol", "pool_type"],
        sync=(
            SyncSpec(
                plan="event", stage=1, symbols="all", start="2026-01-01", workers=1
            ),
        ),
        route_category="trading_events",
        custom_storage=True,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_block_trade",
        route_category="trading_events",
        skip_cache=False,
        api_expose=False,
    ),
    OperationDef(
        method="get_limit_up_pool_detailed",
        api_expose=False,
    ),
    OperationDef(
        method="get_market_anomalies",
        route_category="trading_events",
        skip_cache=False,
    ),
]
