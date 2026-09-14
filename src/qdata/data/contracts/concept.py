"""ConceptMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from datetime import datetime

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

_TODAY_NAIVE = datetime.now().strftime("%Y-%m-%d")

TABLES = [
    TableDef(
        name="concept_list",
        schema={
            "concept_code": "string",
            "concept_name": "string",
            "stock_count": "int64",
            "source": "string",
            "fetch_date": "date",
            "_source": "string",
        },
        primary_key=["concept_code", "fetch_date"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="concepts", stage=1, symbols=None, start=_TODAY_NAIVE, workers=1
            ),
        ),
        route_category="industry",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
    TableDef(
        name="concept_member",
        schema={
            "concept_code": "string",
            "symbol": "string",
            "include_date": "date",
            "fetch_date": "date",
        },
        primary_key=["concept_code", "symbol", "fetch_date"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="static", stage=1, symbols=None, start="2020-01-01", workers=1
            ),
        ),
        route_category="industry",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        provider_method="get_concept_constituents",
    ),
    TableDef(
        name="name_history",
        schema={
            "symbol": "string",
            "effective_date": "date",
            "old_name": "string",
            "new_name": "string",
            "change_reason": "string",
            "_source": "string",
        },
        primary_key=["symbol", "effective_date"],
        partition_by="effective_date",
        route_category="auxiliary",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="st_history",
        schema={
            "symbol": "string",
            "date": "date",
            "st_type": "string",
            "is_st": "bool",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        route_category="auxiliary",
        result_type="list",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
        provider_method="get_st_stocks",
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_stock_industry",
        route_category="auxiliary",
        result_type="dict",
        skip_cache=False,
    ),
]
