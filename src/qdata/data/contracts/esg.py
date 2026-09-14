"""ESGMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, TableDef

TABLES: list[TableDef] = []

OPERATIONS = [
    OperationDef(
        method="get_esg_rating",
        route_category="auxiliary",
        skip_cache=False,
    ),
]
