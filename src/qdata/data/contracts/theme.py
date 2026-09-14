"""ThemeMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, TableDef

TABLES = [
    TableDef(
        name="theme_meta",
        schema={
            "name": "string",
            "description": "string",
            "keywords": "string",
            "source": "string",
        },
        primary_key=["name"],
        partition_by=None,
        route_category="industry",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        provider_method="get_theme_list",
        api_expose=False,
    ),
    TableDef(
        name="theme_stock",
        schema={"theme_name": "string", "symbol": "string", "weight": "float64"},
        primary_key=["theme_name", "symbol"],
        partition_by=None,
        route_category="industry",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        provider_method="get_theme_basket",
        api_expose=False,
    ),
]

OPERATIONS = [
    OperationDef(
        method="resolve_symbol_themes",
        route_category="industry",
        result_type="list",
        skip_cache=False,
        api_expose=False,
    ),
]
