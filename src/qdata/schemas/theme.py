"""主题数据表注册 — theme_meta / theme_stock

theme_meta:  主题元数据（名称、描述、关键词、来源）
theme_stock: 主题->股票映射（theme_name, symbol, weight）

数据存储于 market_data/meta/ 目录，与 concept_list 等标准数据同层。
"""

from __future__ import annotations

from .base import TABLES, CacheTable

THEME_META = CacheTable(
    name="theme_meta",
    partition_by=None,
    ttl_hours=720,
    schema={
        "name": "string",
        "description": "string",
        "keywords": "string",
        "source": "string",
    },
    primary_key=["name"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_theme_list",
    custom_storage=True,
    flatten_enabled=False,
)

THEME_STOCK = CacheTable(
    name="theme_stock",
    partition_by=None,
    ttl_hours=720,
    schema={
        "theme_name": "string",
        "symbol": "string",
        "weight": "float64",
    },
    primary_key=["theme_name", "symbol"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_theme_basket",
    custom_storage=True,
    flatten_enabled=False,
)

TABLES.register(THEME_META)
TABLES.register(THEME_STOCK)

__all__ = [
    "THEME_META",
    "THEME_STOCK",
]
