"""StorageDataSource 读路径不变量 —— 锁住 2026-07-29 全量审计发现的三类缺陷。

见 docs/plans/data_layer_workplan_20260729.md 附录 B。这些缺陷都是"静默"的：
表照常写进 parquet，但本地读路径是死的，router 每次穿透到远端源，只表现为
"慢 + 偶发限流"，不会报错。所以必须用断言锁住，而不是靠人肉复查。
"""

from __future__ import annotations

import ast
import inspect
import pathlib

import pandas as pd
import pytest

from qdata.schemas import TABLES
from qdata.data.abstract_data_source import AbstractDataSource
from qdata.data.storage import StorageDataSource

_STORAGE_PY = pathlib.Path(inspect.getsourcefile(StorageDataSource))


def _storage_class_defs() -> set[str]:
    """StorageDataSource 类体里手写定义的方法名（不含 autogen 动态注入的）。"""
    tree = ast.parse(_STORAGE_PY.read_text(encoding="utf-8"))
    cls = next(
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.ClassDef) and n.name == "StorageDataSource"
    )
    return {
        i.name
        for i in cls.body
        if isinstance(i, (ast.FunctionDef, ast.AsyncFunctionDef))
    }


def _manual_methods_literal() -> set[str]:
    """把 _auto_generate_storage_readers 里的 _manual_methods 字面量抠出来。"""
    tree = ast.parse(_STORAGE_PY.read_text(encoding="utf-8"))
    fn = next(
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef)
        and n.name == "_auto_generate_storage_readers"
    )
    for node in ast.walk(fn):
        if isinstance(node, ast.Assign):
            tgt = node.targets[0]
            if isinstance(tgt, ast.Name) and tgt.id == "_manual_methods":
                return {
                    e.value
                    for e in node.value.elts  # type: ignore[attr-defined]
                    if isinstance(e, ast.Constant) and isinstance(e.value, str)
                }
    msg = "未能在 _auto_generate_storage_readers 里找到 _manual_methods"
    raise AssertionError(msg)


def test_manual_methods_have_real_definitions():
    """B.3: _manual_methods 里的每个名字必须真有手写定义。

    写进来但类里没定义 → autogen 被白白抑制 → 方法落到基类抛
    NotImplementedError → 该表只写不读。`get_dragon_tiger_summary` 曾是
    这样的幻影条目，害了 P0 表 dragon_tiger_detail。
    """
    phantom = _manual_methods_literal() - _storage_class_defs()
    assert not phantom, (
        f"_manual_methods 里这些名字在 StorageDataSource 类体里没有手写定义："
        f"{sorted(phantom)}。它们会白白抑制 autogen reader，导致对应表"
        f"只写不读。要么补手写实现，要么从 _manual_methods 移除。"
    )


def _live_impl_kind(provider_method: str) -> str:
    fn = getattr(StorageDataSource, provider_method, None)
    if fn is None:
        return "MISSING"
    if getattr(fn, "__qualname__", "").startswith("_make_storage_reader"):
        return "AUTOGEN"
    src = inspect.getsourcefile(fn) or ""
    if "abstract_data_source" in src:
        return "BASE"
    if "storage.py" in src:
        return "STORAGE_DEF"
    return src


# B.2/B.3: 这 5 张表正在被 sync 真实写入，本地读路径必须活着。
# dragon_tiger_detail 由 B.3 修复（_manual_methods 幻影条目）；
# daily_basic/commodity_futures_daily 由 B.2 修复（custom_storage 误标，
# 已转普通 autogen）；index_weight/index_spot 由 B.2 修复（补手写 reader，
# 原因见 storage.py 对应方法的 docstring：签名/过滤列不符合 autogen 通用形状）。
_WRITTEN_TABLES_NEED_READER = [
    "dragon_tiger_detail",
    "daily_basic",
    "commodity_futures_daily",
    "index_weight",
    "index_spot",
]


@pytest.mark.parametrize("table", _WRITTEN_TABLES_NEED_READER)
def test_written_tables_are_locally_readable(table):
    """B.2/B.3: 正在被写入的表，StorageDataSource 必须能读。

    否则表现为"只写不读"：数据落进 parquet，但本地缓存读路径是死的，
    router 每次都穿透到远端源——不报错，只是慢 + 偶发限流，容易被忽略。
    """
    t = TABLES.get(table)
    kind = _live_impl_kind(t.provider_method)
    assert kind != "BASE", (
        f"{table} 的 provider_method {t.provider_method} 落到 AbstractDataSource "
        f"基类（抛 NotImplementedError）—— 该表写进 parquet 但读不出来，"
        f"router 每次都会穿透到远端源。"
    )


def test_no_duplicate_method_definitions_in_storage():
    """同一个类里重复定义方法 = 后者静默覆盖前者。

    审计时 storage.py 有 5 组重复（get_interactive_qa / get_stock_hot_rank /
    get_stock_announcement / get_performance_forecast / get_news_data），其中
    get_performance_forecast 两版行为还不一致（死的那版会做
    _infer_exchange_suffix 符号归一，活的那版不做）。
    """
    tree = ast.parse(_STORAGE_PY.read_text(encoding="utf-8"))
    cls = next(
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.ClassDef) and n.name == "StorageDataSource"
    )
    seen: dict[str, list[int]] = {}
    for item in cls.body:
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
            seen.setdefault(item.name, []).append(item.lineno)
    dupes = {k: v for k, v in seen.items() if len(v) > 1}
    assert not dupes, (
        f"StorageDataSource 里有重复方法定义（后者静默覆盖前者，前者是死代码，"
        f"且两版行为可能已经不一致）：{dupes}"
    )


def test_router_category_methods_declared_on_abstract():
    """B.4: _ROUTER_CATEGORY 里的方法应当在 AbstractDataSource 上有声明。

    只在 _ROUTER_CATEGORY 注册、不在抽象层声明，会让除实现方以外的所有源
    在 _try_single_source 里被 getattr(...)->None 静默跳过——能跑，但契约
    缺失，且这正是"加一张表"清单档 A 第 1 步。
    """
    from qdata.data.router import _ROUTER_CATEGORY

    undeclared = sorted(
        m for m in _ROUTER_CATEGORY if not hasattr(AbstractDataSource, m)
    )
    assert not undeclared, (
        f"这些方法在 _ROUTER_CATEGORY 注册了但 AbstractDataSource 上没有声明："
        f"{undeclared}。补一个默认 raise NotImplementedError 的签名即可"
        f"（见工作方案附录 A 档 A 第 1 步）。"
    )


def test_storage_reader_returns_dataframe_not_raises_for_registered_tables():
    """已注册且有 autogen/手写 reader 的表，无数据时应返回空 DataFrame 而非抛错。

    这是 StorageDataSource 的核心契约：它只读本地缓存，"没有缓存"是正常状态。
    """
    sds = StorageDataSource()
    offenders = []
    for name, t in sorted(TABLES.list_all().items()):
        if not t.provider_method:
            continue
        if _live_impl_kind(t.provider_method) != "AUTOGEN":
            continue
        try:
            res = sds.__getattribute__(t.provider_method)()
        except TypeError:
            continue  # 需要必填参数，本测试不构造，跳过
        except Exception as e:
            offenders.append(f"{name}.{t.provider_method} -> {type(e).__name__}: {e}")
            continue
        if not isinstance(res, pd.DataFrame):
            offenders.append(f"{name}.{t.provider_method} 返回 {type(res).__name__}")
    assert not offenders, "autogen reader 在无数据时不应抛错：\n  " + "\n  ".join(
        offenders
    )
