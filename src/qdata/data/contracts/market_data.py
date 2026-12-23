"""MarketDataMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from datetime import datetime, timezone

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

_TODAY_UTC = datetime.now(timezone.utc).strftime("%Y-%m-%d")

TABLES = [
    TableDef(
        name="call_auction",
        schema={
            "symbol": "string",
            "date": "date",
            "time": "string",
            "price": "float64",
            "volume": "float64",
            "amount": "float64",
            "bid_volume": "float64",
            "ask_volume": "float64",
        },
        primary_key=["symbol", "date", "time"],
        sync=(
            SyncSpec(
                plan="event", stage=3, symbols="all", start="2026-04-01", workers=1
            ),
        ),
        route_category="trading_events",
        custom_storage=True,
        timeout=20.0,
    ),
    TableDef(
        name="market_spot",
        schema={
            "symbol": "string",
            "date": "date",
            "close": "float64",
            "change_pct": "float64",
            "volume": "float64",
            "amount": "float64",
            "market_cap": "float64",
            "circulating_market_cap": "float64",
            "pe_ratio": "float64",
            "pb_ratio": "float64",
            "turnover_rate": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(plan="event", stage=7, symbols="all", start=_TODAY_UTC, workers=1),
        ),
        route_category="auxiliary",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
    TableDef(
        name="stk_limit_price",
        route_category="daily",
        schema={
            "symbol": "string",
            "date": "date",
            "limit_up_price": "float64",
            "limit_down_price": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(
                plan="event", stage=2, symbols="all", start="2025-01-01", workers=2
            ),
        ),
        provider_method="get_limit_price",
        api_expose=False,
    ),
    TableDef(
        name="stock_daily",
        schema={
            "symbol": "string",
            "date": "date",
            "open": "float64",
            "high": "float64",
            "low": "float64",
            "close": "float64",
            "pre_close": "float64",
            "change": "float64",
            "change_pct": "float64",
            "amplitude": "float64",
            "volume": "float64",
            "amount": "float64",
            "turnover_rate": "float64",
            "adjust": "string",
            "_source": "string",
        },
        primary_key=["symbol", "date", "adjust"],
        sync=(
            SyncSpec(
                plan="daily", stage=1, symbols="all", start="2020-01-01", workers=4
            ),
        ),
        route_category="daily_ohlcv",
        custom_storage=True,
        session_cache_enabled=True,
        merge_enabled=True,
        flatten_enabled=True,
        flatten_max_lag=60,
        flatten_fields=[
            "close",
            "pre_close",
            "change",
            "change_pct",
            "open",
            "high",
            "low",
            "volume",
            "amount",
        ],
        flatten_key="daily",
        timeout=10.0,
        retry=RetrySpec(max_retries=0, backoff=0.5, backoff_factor=1.0),
    ),
    TableDef(
        name="stock_minute",
        schema={
            "symbol": "string",
            "date": "date",
            "time": "string",
            "open": "float64",
            "high": "float64",
            "low": "float64",
            "close": "float64",
            "volume": "float64",
            "amount": "float64",
            "freq": "string",
            "_source": "string",
        },
        primary_key=["symbol", "date", "time", "freq"],
        route_category="daily_ohlcv",
        custom_storage=True,
    ),
    TableDef(
        name="stock_monthly",
        route_category="daily_ohlcv",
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
        },
        primary_key=["symbol", "date", "adjust"],
        frequency="monthly",
        custom_storage=True,
        flatten_enabled=True,
        flatten_max_lag=60,
        flatten_fields=["close", "open", "high", "low", "volume", "amount"],
        flatten_key="monthly",
        api_expose=False,
    ),
    TableDef(
        name="stock_suspend",
        schema={
            "symbol": "string",
            "date": "date",
            "suspend_type": "string",
            "reason": "string",
            "resume_date": "date",
        },
        primary_key=["symbol", "date"],
        storage_layer="event",
        api_expose=False,
    ),
    TableDef(
        name="stock_weekly",
        route_category="daily_ohlcv",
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
        },
        primary_key=["symbol", "date", "adjust"],
        frequency="weekly",
        custom_storage=True,
        flatten_enabled=True,
        flatten_max_lag=120,
        flatten_fields=["close", "open", "high", "low", "volume", "amount"],
        flatten_key="weekly",
        api_expose=False,
    ),
]

OPERATIONS: list[OperationDef] = []
