"""NewsMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, RetrySpec, TableDef

TABLES = [
    TableDef(
        name="news_sources",
        schema={"source_id": "string", "name": "string", "fetch_date": "date"},
        primary_key=["source_id", "fetch_date"],
        partition_by="fetch_date",
        route_category="news",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_news_data",
        route_category="news",
        skip_cache=False,
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
]
