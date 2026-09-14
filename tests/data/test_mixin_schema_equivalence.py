"""Phase 2 迁移等价性测试：AutoRegistry 从 Mixin 的 __tables__/__operations__
派生出的结果，必须与 schemas/*.py + router.py + plans.py 手写注册的结果完全一致。

对应 docs/design/mixin_schema_unification_plan_20260730.md 验收标准 D。
Phase 2 阶段新旧定义并存：本测试只做只读比较，不改变任何消费者的实际取数路径。
"""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pytest

import qdata.data.abstract_data_source as _ads  # 触发 Mixin 注册
from qdata.data import router
from qdata.data._registry import AutoRegistry
from qdata.data_download.plans import (
    BULK_PLAN,
    CONCEPTS_PLAN,
    DAILY_PLAN,
    EVENT_PLAN,
    FUNDS_PLAN,
    NEWS_PLAN,
    STATIC_PLAN,
)
from qdata.schemas import TABLES

_RESULT_TYPE_RESOLVERS = {
    "dataframe": pd.DataFrame,
    "dict": dict,
    "list": list,
    "datetime_index": pd.DatetimeIndex,
}

_KNOWN_PRE_EXISTING_FLATTEN_DRIFT = {
    # industry 表的 flatten_fields 早于本次迁移就与 schema 不一致
    # （schema 已改名 industry_l1/l2/l3），详见 _registry.py 的 warning。
    "industry",
}

# legacy operations（get_dividend_plan 等 8 个不属于任何 Mixin 契约的方法）由
# conftest.py::_register_legacy_operations_once 在整个测试会话里只登记一次，
# 避免多个测试模块重复调用 register_legacy_operations 互相报"重复注册"。

# EVENT_PLAN 里的死配置：这两个 stage 引用的表名从未在 TABLES 注册过，也没有
# 对应的 custom fetch handler（搜索全仓库确认），今天跑 `data sync event` 时
# 这两个 stage 已经是静默 no-op。TableDef.sync 只能挂在真实表上，无法伪造一个
# 不存在的表来复现这个死配置，这里显式排除并记录，而不是悄悄让测试通过。
_DEAD_EVENT_STAGE_TABLES = {"news_sentiment", "consensus_snapshot"}


@pytest.fixture(scope="module")
def snapshot():
    return AutoRegistry.get().build()


def _normalize_router_extra(extra: dict) -> dict:
    """去掉显式声明的默认值 {"_result_type": pd.DataFrame}。

    手写 router.py 里有的方法显式写了这一项，有的方法干脆不写，两者对
    _empty_result() 等消费者行为完全等价，只在比较时做归一化。
    """
    resolved = dict(extra)
    if resolved.get("_result_type") is pd.DataFrame:
        del resolved["_result_type"]
    return resolved


def _resolve_derived_router_entry(category: str, extra: dict) -> tuple[str, dict]:
    resolved = dict(extra)
    if "_result_type" in resolved:
        resolved["_result_type"] = _RESULT_TYPE_RESOLVERS[resolved["_result_type"]]
    return category, _normalize_router_extra(resolved)


def test_cache_tables_match_live_registry(snapshot):
    live = TABLES.list_all()
    assert set(snapshot.cache_tables.keys()) == set(live.keys())
    mismatches = []
    for name, derived in snapshot.cache_tables.items():
        if derived != live[name]:
            mismatches.append((name, derived, live[name]))
    assert not mismatches, "\n".join(
        f"{name}:\n  derived={d}\n  live=   {live_val}"
        for name, d, live_val in mismatches
    )


def test_router_category_matches(snapshot):
    derived = {
        method: _resolve_derived_router_entry(cat, extra)
        for method, (cat, extra) in snapshot.router_category.items()
    }
    live = {
        method: (cat, _normalize_router_extra(extra))
        for method, (cat, extra) in router._ROUTER_CATEGORY.items()
    }
    assert derived == live


def test_retry_config_matches(snapshot):
    live = {k: v for k, v in router._RETRY_CONFIG.items() if k != "_default"}
    assert snapshot.retry_config == live


def test_timeout_overrides_match(snapshot):
    assert snapshot.timeout_overrides == router._SOURCE_CALL_TIMEOUT_OVERRIDES


def test_method_alias_table_matches(snapshot):
    assert snapshot.method_alias_table == router._METHOD_ALIAS_TABLE


def test_api_methods_match(snapshot):
    import qdata.data as data_pkg

    assert set(snapshot.api_methods) == set(data_pkg._API_METHODS)


def _stage_dicts_for_plan(plan_stages) -> list[dict]:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return [
        {
            "tables": sorted(st.tables),
            "symbols": st.symbols,
            "start_date": st.start_date,
            "end_date": st.end_date or today,
            "workers": st.workers,
            "force": st.force,
        }
        for st in plan_stages
    ]


def _stage_dicts_from_snapshot(snapshot, plan_name: str) -> list[dict]:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return [
        {
            "tables": sorted(st["tables"]),
            "symbols": st["symbols"],
            "start_date": st["start_date"],
            "end_date": st["end_date"] or today,
            "workers": st["workers"],
            "force": st["force"],
        }
        for st in snapshot.sync_plan_stages.get(plan_name, [])
    ]


@pytest.mark.parametrize(
    ("plan_name", "live_plan"),
    [
        ("daily", DAILY_PLAN),
        ("bulk", BULK_PLAN),
        ("event", EVENT_PLAN),
        ("concepts", CONCEPTS_PLAN),
        ("funds", FUNDS_PLAN),
        ("news", NEWS_PLAN),
        ("static", STATIC_PLAN),
    ],
)
def test_sync_plan_stages_match(snapshot, plan_name, live_plan):
    derived = _stage_dicts_from_snapshot(snapshot, plan_name)
    live = [
        st
        for st in _stage_dicts_for_plan(live_plan.stages)
        if not (set(st["tables"]) & _DEAD_EVENT_STAGE_TABLES)
    ]
    assert derived == live


def test_flatten_config_matches_except_documented_drift(snapshot):
    from qdata.schemas import build_flatten_config

    live = build_flatten_config()

    # 用 AutoRegistry 内部收集的 TableDef 重新计算一次 flatten_key 映射，
    # 与 schemas.build_flatten_config() 的输出比较（industry 除外，见上）。
    derived = {}
    reg = AutoRegistry.get()
    for name, td in reg._tables.items():
        if not td.flatten_enabled:
            continue
        key = td.flatten_key or name
        entry = {"enabled": True, "max_lag": td.flatten_max_lag}
        if td.flatten_fields is not None:
            entry["fields"] = list(td.flatten_fields)
        derived[key] = entry

    live_filtered = {
        k: v for k, v in live.items() if k not in _KNOWN_PRE_EXISTING_FLATTEN_DRIFT
    }
    derived_filtered = {
        k: v for k, v in derived.items() if k not in _KNOWN_PRE_EXISTING_FLATTEN_DRIFT
    }
    assert derived_filtered == live_filtered
