"""注册 schema 内部一致性 —— Phase 0.3（docs/plans/data_layer_workplan_20260729.md）。

遍历 TABLES.list_all()，检查每张表的 CacheTable 定义内部自洽：primary_key
是 schema 的子集、partition_by 在 schema 里、provider_method（如有）在
AbstractDataSource 上有声明。用纯反射，不依赖真实 data_cache/。
"""

from __future__ import annotations

from qdata.schemas import TABLES
from qdata.data.abstract_data_source import AbstractDataSource


def test_primary_key_is_subset_of_schema():
    offenders = [
        f"{name}: primary_key 列 '{pk}' 不在 schema 里"
        for name, t in sorted(TABLES.list_all().items())
        for pk in (t.primary_key or [])
        if pk not in set(t.schema or {})
    ]
    assert not offenders, "\n  ".join(offenders)


def test_partition_by_is_in_schema():
    offenders = []
    for name, t in sorted(TABLES.list_all().items()):
        if t.partition_by and t.partition_by not in (t.schema or {}):
            offenders.append(f"{name}: partition_by '{t.partition_by}' 不在 schema 里")
    assert not offenders, "\n  ".join(offenders)


def test_provider_method_declared_on_abstract_data_source():
    """provider_method 是"该表由哪个数据源方法产出"的声明，方法必须真的存在。"""
    offenders = []
    for name, t in sorted(TABLES.list_all().items()):
        if t.provider_method and not hasattr(AbstractDataSource, t.provider_method):
            offenders.append(f"{name}: provider_method '{t.provider_method}' 不存在于 AbstractDataSource")
    assert not offenders, "\n  ".join(offenders)


def test_schema_columns_have_recognized_dtype():
    """schema 里的类型字符串必须是已知类型，拼写错误会让写侧 normalize 静默失效。"""
    known = {"string", "date", "datetime", "timestamp", "float64", "int64", "bool"}
    offenders = []
    for name, t in sorted(TABLES.list_all().items()):
        for col, dtype in (t.schema or {}).items():
            if dtype not in known:
                offenders.append(f"{name}.{col}: 未知类型 '{dtype}'")
    assert not offenders, "\n  ".join(offenders)


def test_table_names_are_unique_and_match_registration_key():
    """CacheTable.name 必须和 TABLES.list_all() 的 key 一致（防止注册时手滑）。"""
    offenders = []
    for key, t in TABLES.list_all().items():
        if t.name != key:
            offenders.append(f"注册 key='{key}' 但 CacheTable.name='{t.name}'")
    assert not offenders, "\n  ".join(offenders)
