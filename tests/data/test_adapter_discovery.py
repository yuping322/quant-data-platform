"""Phase 3 迁移等价性测试：adapter 的 SOURCE_SPEC + discover_adapters() 派生出的
method_priority / method_source_strategy，必须与 router.py 手写的
_METHOD_PRIORITY / _METHOD_SOURCE_STRATEGY 在"实际会解析出的候选源顺序"上完全
一致（AutoDataSource._get_sources_for_method 的行为对等，而不是逐字节比较
内部 dict 结构——见 mixin_schema_unification_plan_20260730.md 附录，Phase 3
允许把 strategy/priority 两种历史写法统一成 binding + priority + role）。

对应验收标准 B：一文件接入新数据源；讨论见迁移中发现的死绑定小节。
"""

from __future__ import annotations

import pytest

import qdata.data.abstract_data_source as _ads  # 触发 Mixin 注册
from qdata.data import router
from qdata.data._registry import AutoRegistry
from qdata.data.adapter_discovery import (
    discover_adapters,
    routed_sources,
    unavailable_adapters,
)

# legacy operations 由 conftest.py::_register_legacy_operations_once 登记，
# 整个测试会话只跑一次，避免和 test_mixin_schema_equivalence.py 重复注册冲突。

# 迁移中发现的死绑定：router.py 的 _METHOD_PRIORITY/_METHOD_SOURCE_STRATEGY
# 里列了这些 (method, source) 候选，但该 source 从未真正实现这个方法——要么
# 完全没有同名方法（继承自 Mixin 的默认 NotImplementedError 占位），要么显式
# override 成只 raise NotImplementedError。调用时会立刻失败、被路由器捕获后
# 跳到下一个候选，属于"配置了但从未真正生效"的历史遗留死配置。
# AutoRegistry 的 binding 校验（_is_trivial_not_implemented + 直接实现检查）
# 就是为了捕获这类问题而设计的，因此这里不复现它们，只如实记录。
_KNOWN_DEAD_PRIORITY_ENTRIES = {
    ("get_daily_basic", "akshare"),
    ("get_daily_basic", "eastmoney"),
    ("get_theme_basket", "eastmoney"),
    ("get_theme_list", "eastmoney"),
    ("resolve_symbol_themes", "eastmoney"),
    ("get_index_components", "efinance"),
    ("get_news_flash", "newsnow"),
    ("get_realtime_news", "newsnow"),
}


@pytest.fixture(scope="module")
def snapshot():
    discover_adapters()
    return AutoRegistry.get().build()


_ROUTED_SOURCES = {
    "akshare",
    "baostock",
    "eastmoney",
    "efinance",
    "joinquant",
    "lixinger",
    "mootdx",
    "newsnow",
    "tickflow",
    "tushare",
}


def test_all_ten_routed_sources_accounted_for(snapshot):
    """每个来源要么被发现，要么被显式记为"缺可选依赖"，不能凭空消失。

    只装核心依赖的干净环境里 akshare/tushare 等 SDK 不存在，但这不允许表现为
    "源列表短了一截"——那和真正丢了一个 adapter 无法区分。
    """
    assert routed_sources() == _ROUTED_SOURCES
    assert set(snapshot.source_specs.keys()) == set(snapshot.source_factories.keys())
    assert set(snapshot.source_specs.keys()) | set(unavailable_adapters()) == _ROUTED_SOURCES


def test_unavailable_adapters_explain_themselves():
    """不可用的 adapter 必须给出原因，而不是一个空占位。"""
    for source, reason in unavailable_adapters().items():
        assert source in _ROUTED_SOURCES
        assert reason.strip(), f"{source} 被标记为不可用但没有说明原因"


def _live_sources_for_method(method: str) -> list[str]:
    """复刻 AutoDataSource._get_sources_for_method 的解析逻辑（不含
    self._sources 过滤，因为这里只关心配置本身，不关心运行时是否成功实例化）。
    """
    strategy = router._METHOD_SOURCE_STRATEGY.get(method)
    if strategy:
        return list(strategy.get("primary", [])) + list(strategy.get("backup", []))
    if method in router._METHOD_PRIORITY:
        return list(router._METHOD_PRIORITY[method])
    return []


def test_method_priority_matches_live_resolution_order(snapshot):
    all_methods = set(router._METHOD_SOURCE_STRATEGY.keys()) | set(
        router._METHOD_PRIORITY.keys()
    )
    mismatches = []
    for method in sorted(all_methods):
        live_order = [
            s
            for s in _live_sources_for_method(method)
            if (method, s) not in _KNOWN_DEAD_PRIORITY_ENTRIES
        ]
        derived_order = snapshot.method_priority.get(method, [])
        if derived_order != live_order:
            mismatches.append((method, derived_order, live_order))
    assert not mismatches, "\n".join(
        f"{m}: derived={d} live(去掉死绑定后)={live_order}"
        for m, d, live_order in mismatches
    )


def test_no_binding_targets_a_known_dead_entry():
    """反向校验：_KNOWN_DEAD_PRIORITY_ENTRIES 里记录的每一条，在真实 adapter
    代码里确实要么没有直接实现、要么是纯 raise NotImplementedError 占位——
    不是我们凭空猜的，是 AutoRegistry 的 binding 校验会拒绝的东西。
    这个测试防止将来有人"顺手"在 adapter 里补上真实实现后，忘记把对应条目
    从死绑定清单里删掉、也忘了给它补一个真正的 SourceBinding。
    """
    required = {s for _, s in _KNOWN_DEAD_PRIORITY_ENTRIES}
    blocked = required & set(unavailable_adapters())
    if blocked:
        pytest.skip(f"需要可选 provider SDK 才能校验死绑定: {sorted(blocked)}")

    from qdata.data.akshare_adapter import AKShareDataSource
    from qdata.data.eastmoney_adapter import EastMoneyDataSource
    from qdata.data.efinance_adapter import EFinanceDataSource
    from qdata.data.newsnow_adapter import NewsNowDataSource

    adapters = {
        "akshare": AKShareDataSource,
        "eastmoney": EastMoneyDataSource,
        "efinance": EFinanceDataSource,
        "newsnow": NewsNowDataSource,
    }
    for method, source in _KNOWN_DEAD_PRIORITY_ENTRIES:
        cls = adapters[source]
        impl = vars(cls).get(method)
        assert impl is None or _raises_not_implemented(impl), (
            f"{source}.{method} 现在看起来是真实实现了，"
            "应该从 _KNOWN_DEAD_PRIORITY_ENTRIES 移除并补上真正的 SourceBinding"
        )


def _raises_not_implemented(func) -> bool:
    import ast
    import inspect
    import textwrap

    try:
        source = inspect.getsource(func)
    except (OSError, TypeError):
        return False
    tree = ast.parse(textwrap.dedent(source))
    body = tree.body[0].body
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
    ):
        body = body[1:]
    return any(isinstance(stmt, ast.Raise) for stmt in body)
