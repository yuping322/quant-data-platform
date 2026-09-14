"""Schema 注册表完整性常驻测试（事件 1 universe 回归锁）。

背景：docs/reference/adapter_change_retrospective.md 事件 1 —— pipeline 引入
universe 路由时假设所有 schema 已标注 universe，但 commodity_futures_daily 缺失
导致期货用股票代码拉数（P0）。本测试把 docs/design/adapter_column_contract_plan_20260726.md
§5.3 的四项断言固化为 CI 常驻检查：

1. 每张表的 universe 在 get_symbols_for_universe 支持集合内（不触发静默 fallback）
2. 每张表的 provider_method 至少在 5 个主 adapter 之一上实现
3. partition_by 列在 schema 中
4. 无 provider_method 的表必须有 custom handler / custom_storage / 显式豁免
"""

from __future__ import annotations

import importlib
import inspect

import pytest

from qdata.schemas import TABLES
from qdata.core.symbols import SUPPORTED_UNIVERSES

MAIN_ADAPTERS = [
    ("qdata.data.tushare_adapter", "TushareDataSource"),
    ("qdata.data.akshare_adapter", "AKShareDataSource"),
    ("qdata.data.baostock_adapter", "BaoStockDataSource"),
    ("qdata.data.eastmoney_adapter", "EastMoneyDataSource"),
    ("qdata.data.efinance_adapter", "EFinanceDataSource"),
]

# 无 provider_method 但有合法带外写入路径的表（显式台账，新增需附理由）
# - news_raw: 由 qdata/data/news/raw_collector.py 独立采集写入
NO_PROVIDER_ALLOWLIST = {"news_raw"}


@pytest.fixture(scope="module")
def adapter_method_names() -> set[str]:
    """Adapter 方法名集合。

    缺少可选 provider SDK 时不能把"没装 akshare"伪装成"这批表没有实现"——
    那样断言会指向错误的原因。此时显式 skip，并由
    test_adapter_discovery.py::test_all_ten_routed_sources_accounted_for
    负责保证缺失本身是可见的。
    """
    names: set[str] = set()
    unavailable: list[str] = []
    for mod_name, cls_name in MAIN_ADAPTERS:
        try:
            mod = importlib.import_module(mod_name)
        except ImportError as exc:
            unavailable.append(f"{mod_name} ({exc})")
            continue
        cls = getattr(mod, cls_name)
        names |= {n for n, _ in inspect.getmembers(cls, inspect.isfunction)}
    if unavailable:
        pytest.skip("需要可选 provider SDK: " + ", ".join(sorted(unavailable)))
    return names


@pytest.fixture(scope="module")
def fetcher_handler_names() -> set[str]:
    from qdata.data_download.fetcher import _table_handlers

    return set(_table_handlers)


class TestUniverseIntegrity:
    def test_all_tables_have_valid_universe(self) -> None:
        """事件 1 回归锁：universe 必须在支持集合内，否则静默 fallback 到 stocks。"""
        bad = [
            (name, t.universe)
            for name, t in TABLES.list_all().items()
            if t.universe not in SUPPORTED_UNIVERSES
        ]
        assert not bad, f"invalid universes: {bad}"

    def test_every_supported_universe_resolves(self) -> None:
        """每个被表引用的 universe 调用 get_symbols_for_universe 不抛异常。"""
        from qdata.core.symbols import get_symbols_for_universe

        used = {t.universe for t in TABLES.list_all().values()}
        for universe in sorted(used):
            result = get_symbols_for_universe(universe)
            assert isinstance(result, list), f"{universe} -> {type(result)}"


class TestProviderMethodIntegrity:
    def test_provider_method_implemented_somewhere(
        self, adapter_method_names: set[str]
    ) -> None:
        missing = [
            (name, t.provider_method)
            for name, t in TABLES.list_all().items()
            if t.provider_method and t.provider_method not in adapter_method_names
        ]
        assert not missing, f"provider_method not implemented in any adapter: {missing}"

    def test_no_provider_tables_have_write_path(
        self, fetcher_handler_names: set[str]
    ) -> None:
        """无 provider_method 的表必须有 custom handler / custom_storage / 豁免。"""
        orphan = []
        for name, t in TABLES.list_all().items():
            if t.provider_method:
                continue
            if t.custom_storage or name in fetcher_handler_names:
                continue
            if name in NO_PROVIDER_ALLOWLIST:
                continue
            orphan.append(name)
        assert not orphan, (
            f"tables without any write path: {orphan}; "
            f"若为带外写入请加入 NO_PROVIDER_ALLOWLIST 并注明理由"
        )


class TestSchemaShape:
    def test_partition_col_in_schema(self) -> None:
        bad = [
            (name, t.partition_by)
            for name, t in TABLES.list_all().items()
            if t.partition_by and t.partition_by not in t.schema
        ]
        assert not bad, f"partition_by not in schema: {bad}"

    def test_schema_nonempty(self) -> None:
        bad = [name for name, t in TABLES.list_all().items() if not t.schema]
        assert not bad, f"empty schema: {bad}"
