"""因子数据 schema 定义。

因子数据（pipeline 产出的因子 parquet）使用动态列模式：
- 固定列为 symbol（string）和 date（date）
- 因子列数量/名称不固定，统一为 float64 类型

使用方式：
    from qdata.core.store.normalize import normalize_for_storage
    from qdata.schemas.factor_schemas import FACTOR_BASE_SCHEMA

    data = normalize_for_storage(
        df,
        schema=FACTOR_BASE_SCHEMA,
        primary_key=["symbol", "date"],
        preserve_extra=True,  # 保留因子列
    )
"""

from __future__ import annotations

# 因子数据基表 schema（symbol + date 固定，因子列动态保留）
FACTOR_BASE_SCHEMA: dict[str, str] = {
    "symbol": "string",
    "date": "date",
}
