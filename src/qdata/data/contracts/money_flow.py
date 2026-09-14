"""MoneyFlowMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

_30D_AGO_UTC = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%d")

TABLES = [
    TableDef(
        name="money_flow",
        schema={
            "symbol": "string",
            "date": "date",
            "net_inflow": "float64",
            "super_large_net_inflow": "float64",
            "large_net_inflow": "float64",
            "medium_net_inflow": "float64",
            "small_net_inflow": "float64",
            "net_inflow_pct": "float64",
            "super_large_net_inflow_pct": "float64",
            "large_net_inflow_pct": "float64",
            "medium_net_inflow_pct": "float64",
            "small_net_inflow_pct": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=9, symbols="all", start=_30D_AGO_UTC, workers=2
            ),
        ),
        route_category="northbound",
        priority="P1",
        concurrent_fetch=True,
        flatten_enabled=True,
        flatten_max_lag=20,
        flatten_fields=["net_inflow", "super_large_net_inflow", "large_net_inflow"],
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="north_holdings",
        schema={
            "symbol": "string",
            "date": "date",
            "holding_shares": "float64",
            "holding_ratio": "float64",
            "hold_amount": "float64",
            "change_ratio": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=9, symbols="all", start=_30D_AGO_UTC, workers=2
            ),
        ),
        route_category="northbound",
        ttl_hours=24,
        priority="P1",
        concurrent_fetch=True,
        retry=RetrySpec(max_retries=2, backoff=2.0, backoff_factor=2.0),
        provider_method="get_north_money_holdings",
    ),
    TableDef(
        name="north_money",
        schema={
            "date": "date",
            "net_inflow": "float64",
            "sh_north_net_inflow": "float64",
            "sz_north_net_inflow": "float64",
            "north_net_inflow": "float64",
            "south_net_inflow": "float64",
            "_source": "string",
        },
        primary_key=["date"],
        sync=(
            SyncSpec(
                plan="daily", stage=8, symbols=None, start=_30D_AGO_UTC, workers=1
            ),
        ),
        route_category="northbound",
        priority="P1",
        storage_entity_col=None,
        custom_storage=True,
        merge_enabled=True,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
]

OPERATIONS: list[OperationDef] = []
