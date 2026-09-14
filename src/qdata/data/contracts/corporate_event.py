"""CorporateEventMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

TABLES = [
    TableDef(
        name="equity_pledge",
        schema={
            "symbol": "string",
            "announce_date": "date",
            "pledgor": "string",
            "pledgee": "string",
            "pledge_shares": "float64",
            "pledge_ratio": "float64",
            "total_pledge_ratio": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "announce_date", "pledgor"],
        partition_by="announce_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=6, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        concurrent_fetch=True,
        session_cache_enabled=True,
    ),
    TableDef(
        name="goodwill",
        schema={
            "symbol": "string",
            "report_date": "date",
            "goodwill": "float64",
            "goodwill_impairment": "float64",
            "net_profit": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "report_date"],
        partition_by="report_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=7, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="financials",
        ttl_hours=2160,
        storage_layer="quarterly",
        frequency="quarterly",
        provider_method="get_goodwill_data",
    ),
    TableDef(
        name="institutional_research",
        schema={
            "symbol": "string",
            "survey_date": "date",
            "institution": "string",
            "num_participants": "int64",
            "summary": "string",
            "_source": "string",
        },
        primary_key=["symbol", "survey_date", "institution"],
        partition_by="survey_date",
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        priority="P2",
        timeout=30.0,
        retry=RetrySpec(max_retries=1, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="performance_express",
        schema={
            "symbol": "string",
            "announce_date": "date",
            "period": "string",
            "operating_revenue": "float64",
            "net_profit": "float64",
            "eps": "float64",
            "roe": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "announce_date", "period"],
        partition_by="announce_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=7, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="financials",
        ttl_hours=720,
        storage_layer="event",
    ),
    TableDef(
        name="performance_forecast",
        schema={
            "symbol": "string",
            "announce_date": "date",
            "period": "string",
            "forecast_type": "string",
            "net_profit_lower": "float64",
            "net_profit_upper": "float64",
            "change_ratio_lower": "float64",
            "change_ratio_upper": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "announce_date", "period"],
        partition_by="announce_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=7, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="financials",
        ttl_hours=720,
        storage_layer="event",
        session_cache_enabled=True,
        flatten_enabled=True,
        flatten_fields=[
            "net_profit_lower",
            "net_profit_upper",
            "change_ratio_lower",
            "change_ratio_upper",
        ],
    ),
    TableDef(
        name="repurchase",
        schema={
            "symbol": "string",
            "announce_date": "date",
            "repurchase_shares": "float64",
            "repurchase_amount": "float64",
            "price_low": "float64",
            "price_high": "float64",
            "status": "string",
            "_source": "string",
        },
        primary_key=["symbol", "announce_date"],
        partition_by="announce_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=7, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        session_cache_enabled=True,
        provider_method="get_repurchase_data",
    ),
    TableDef(
        name="restricted_release",
        schema={
            "symbol": "string",
            "release_date": "date",
            "release_shares": "float64",
            "release_ratio": "float64",
            "release_market_value": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "release_date"],
        partition_by="release_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=6, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        session_cache_enabled=True,
        flatten_enabled=True,
        flatten_fields=["release_shares", "release_ratio", "release_market_value"],
    ),
    TableDef(
        name="stock_pledge_detail",
        schema={
            "symbol": "string",
            "announce_date": "date",
            "pledgor": "string",
            "pledgee": "string",
            "pledge_shares": "float64",
            "pledge_ratio": "float64",
            "total_shares_pledged": "float64",
            "total_shares": "float64",
        },
        primary_key=["symbol", "announce_date", "pledgor"],
        partition_by="announce_date",
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        priority="P2",
        provider_method="get_pledge_detail",
        api_expose=False,
    ),
]

OPERATIONS: list[OperationDef] = []
