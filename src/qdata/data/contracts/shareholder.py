"""ShareholderMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, SyncSpec, TableDef

TABLES = [
    TableDef(
        name="institution_holdings",
        schema={
            "symbol": "string",
            "report_date": "date",
            "institution_code": "string",
            "institution_name": "string",
            "holding_shares": "float64",
            "holding_ratio": "float64",
            "change": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "report_date", "institution_code"],
        partition_by="report_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=6, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=2160,
        storage_layer="quarterly",
        frequency="quarterly",
        priority="P2",
    ),
    TableDef(
        name="shareholder",
        schema={
            "symbol": "string",
            "report_date": "date",
            "num_shareholders": "float64",
            "num_shareholders_change": "float64",
            "num_shareholders_change_pct": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "report_date"],
        partition_by="report_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=5, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=2160,
        storage_layer="quarterly",
        frequency="quarterly",
        priority="P2",
        concurrent_fetch=True,
        session_cache_enabled=True,
        merge_enabled=True,
        flatten_enabled=True,
        flatten_fields=[
            "num_shareholders",
            "num_shareholders_change",
            "num_shareholders_change_pct",
        ],
        provider_method="get_shareholder_data",
    ),
    TableDef(
        name="shareholder_changes",
        schema={
            "symbol": "string",
            "announce_date": "date",
            "shareholder": "string",
            "change_shares": "float64",
            "change_ratio": "float64",
            "change_reason": "string",
            "after_shares": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "announce_date", "shareholder"],
        partition_by="announce_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=6, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="event",
        priority="P2",
    ),
    TableDef(
        name="top10_float_shareholders",
        schema={
            "symbol": "string",
            "report_date": "date",
            "rank": "int64",
            "shareholder_name": "string",
            "holding_shares": "float64",
            "holding_ratio": "float64",
            "change": "float64",
        },
        primary_key=["symbol", "report_date", "rank"],
        partition_by="report_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=4, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=2160,
        storage_layer="quarterly",
        frequency="quarterly",
        priority="P2",
    ),
    TableDef(
        name="top_shareholders",
        schema={
            "symbol": "string",
            "report_date": "date",
            "rank": "int64",
            "shareholder_name": "string",
            "holding_shares": "float64",
            "holding_ratio": "float64",
            "change": "float64",
            "shareholder_type": "string",
            "_source": "string",
        },
        primary_key=["symbol", "report_date", "rank"],
        partition_by="report_date",
        sync=(
            SyncSpec(
                plan="bulk", stage=4, symbols="all", start="2024-01-01", workers=2
            ),
        ),
        route_category="auxiliary",
        ttl_hours=2160,
        storage_layer="quarterly",
        frequency="quarterly",
        priority="P2",
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_management_holdings",
        route_category="auxiliary",
        skip_cache=False,
    ),
]
