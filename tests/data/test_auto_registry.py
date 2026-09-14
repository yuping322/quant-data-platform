"""AutoRegistry 单元测试：注册、冲突检测、能力声明校验、快照派生。

对应 docs/design/mixin_schema_unification_plan_20260730.md Phase 1。
"""

from __future__ import annotations

from abc import ABC

import pytest

from qdata.data._registry import (
    AutoRegistry,
    RegistryError,
    RegistryMeta,
    SourceBinding,
    SourceSpec,
)
from qdata.schemas.base import (
    OperationDef,
    RetrySpec,
    SyncSpec,
    TableDef,
)


@pytest.fixture(autouse=True)
def _isolated_registry():
    """重置为空 registry 跑测试，结束后把原来的单例（可能已装了真实 Mixin
    数据）换回去——真实 Mixin 只在 abstract_data_source 模块导入时通过
    RegistryMeta 注册一次，reset 之后没有办法重新触发，必须显式恢复，否则
    会污染同一进程里其它依赖真实 registry 状态的测试
    （如 test_mixin_schema_equivalence.py）。
    """
    original = AutoRegistry._instance
    AutoRegistry.reset_for_test()
    yield
    with AutoRegistry._instance_lock:
        AutoRegistry._instance = original


def _make_table(**overrides) -> TableDef:
    defaults = {
        "name": "demo_table",
        "schema": {"symbol": "string", "date": "date", "value": "float64"},
        "primary_key": ["symbol", "date"],
        "route_category": "demo",
    }
    defaults.update(overrides)
    return TableDef(**defaults)


class _DemoAdapter:
    def get_demo_table(self, symbol=None, start_date=None, end_date=None):
        return None


def test_register_mixin_and_build_cache_table():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    snap = AutoRegistry.get().build()
    assert "demo_table" in snap.cache_tables
    ct = snap.cache_tables["demo_table"]
    assert ct.provider_method == "get_demo_table"
    assert ct.primary_key == ["symbol", "date"]
    assert snap.router_category["get_demo_table"] == ("demo", {})


def test_provider_method_none_forces_no_auto_handler_but_stays_routable():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table(provider_method=None, route_category="demo")]

    snap = AutoRegistry.get().build()
    assert snap.cache_tables["demo_table"].provider_method is None
    # 仍然可路由：route method 用自动推导的 get_demo_table
    assert "get_demo_table" in snap.router_category


def test_duplicate_table_registration_raises():
    class MixinA(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    with pytest.raises(RegistryError, match="已由 MixinA 注册"):

        class MixinB(ABC, metaclass=RegistryMeta):
            __tables__ = [_make_table()]


def test_operation_method_collides_with_table_method_raises():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]
        __operations__ = [OperationDef(method="get_demo_table")]

    with pytest.raises(RegistryError, match="方法名冲突"):
        AutoRegistry.get().build()


def test_missing_primary_key_column_raises():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table(primary_key=["not_in_schema"])]

    with pytest.raises(RegistryError, match="主键"):
        AutoRegistry.get().build()


def test_missing_partition_by_raises():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table(partition_by="missing_col")]

    with pytest.raises(RegistryError, match="partition_by"):
        AutoRegistry.get().build()


def test_missing_flatten_field_only_warns(caplog):
    # flatten_fields 与 schema 不一致目前只警告不报错（见 _registry.py 里对
    # industry 表历史遗留问题的说明），构建仍应成功。
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [
            _make_table(partition_by="date", flatten_fields=["not_in_schema"])
        ]

    with caplog.at_level("WARNING"):
        AutoRegistry.get().build()
    assert "flatten_fields" in caplog.text


def test_binding_to_unknown_contract_raises():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    spec = SourceSpec(
        name="demo_source",
        adapter_type=_DemoAdapter,
        bindings=(SourceBinding(contract="no_such_table", priority=10),),
    )
    AutoRegistry.get().register_source(spec, _DemoAdapter)
    with pytest.raises(RegistryError, match="未知 contract"):
        AutoRegistry.get().build()


def test_binding_to_unimplemented_method_raises():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    class _StubAdapter:
        pass

    spec = SourceSpec(
        name="demo_source",
        adapter_type=_StubAdapter,
        bindings=(SourceBinding(contract="demo_table", priority=10),),
    )
    AutoRegistry.get().register_source(spec, _StubAdapter)
    with pytest.raises(RegistryError, match="没有直接实现"):
        AutoRegistry.get().build()


def test_binding_to_method_that_only_raises_not_implemented_rejected():
    """多个真实 adapter（baostock/efinance/tickflow）会显式 override 某些方法，
    整个函数体只有 raise NotImplementedError(...)，用来标注"不支持"。这种方法
    在 vars(cls) 里能查到、语法上"直接实现"了，但语义上不是支持，不能通过
    binding 校验（见 _registry.py::_is_trivial_not_implemented）。
    """

    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    class _ExplicitlyUnsupportedAdapter:
        def get_demo_table(self, symbol=None, start_date=None, end_date=None):
            """文档说明这里不支持。"""
            # 必须是单条 raise 语句（不能先赋值 msg 再 raise）——这是在还原
            # baostock/efinance/tickflow 里真实存在的写法，_is_trivial_not_
            # implemented() 就是按"函数体只有一条 raise"识别这种占位的。
            raise NotImplementedError("this source does not support demo_table")  # noqa: EM101

    spec = SourceSpec(
        name="demo_source",
        adapter_type=_ExplicitlyUnsupportedAdapter,
        bindings=(SourceBinding(contract="demo_table", priority=10),),
    )
    AutoRegistry.get().register_source(spec, _ExplicitlyUnsupportedAdapter)
    with pytest.raises(RegistryError, match="只是显式 raise NotImplementedError"):
        AutoRegistry.get().build()


def test_duplicate_source_registration_raises():
    spec = SourceSpec(name="demo_source", adapter_type=_DemoAdapter, bindings=())
    AutoRegistry.get().register_source(spec, _DemoAdapter)
    with pytest.raises(RegistryError, match="重复注册"):
        AutoRegistry.get().register_source(spec, _DemoAdapter)


def test_method_priority_and_strategy_derived_from_bindings():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    class _BackupAdapter:
        def get_demo_table(self, symbol=None, start_date=None, end_date=None):
            return None

    AutoRegistry.get().register_source(
        SourceSpec(
            name="primary_source",
            adapter_type=_DemoAdapter,
            bindings=(
                SourceBinding(contract="demo_table", priority=10, role="primary"),
            ),
        ),
        _DemoAdapter,
    )
    AutoRegistry.get().register_source(
        SourceSpec(
            name="backup_source",
            adapter_type=_BackupAdapter,
            bindings=(
                SourceBinding(contract="demo_table", priority=20, role="backup"),
            ),
        ),
        _BackupAdapter,
    )

    snap = AutoRegistry.get().build()
    assert snap.method_priority["get_demo_table"] == ["primary_source", "backup_source"]
    assert snap.method_source_strategy["get_demo_table"] == {
        "primary": ["primary_source"],
        "backup": ["backup_source"],
        "degrade_gracefully": True,
    }


def test_retry_and_timeout_only_emitted_when_set():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [
            _make_table(
                timeout=5.0,
                retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
            )
        ]

    snap = AutoRegistry.get().build()
    assert snap.timeout_overrides == {"get_demo_table": 5.0}
    assert snap.retry_config == {
        "get_demo_table": {"max_retries": 2, "backoff": 1.0, "backoff_factor": 2.0}
    }


def test_sync_plan_stages_group_by_plan_and_stage():
    class MixinA(ABC, metaclass=RegistryMeta):
        __tables__ = [
            _make_table(
                name="t1",
                sync=(
                    SyncSpec(
                        plan="daily",
                        stage=1,
                        symbols="all",
                        start="2020-01-01",
                        workers=4,
                    ),
                ),
            )
        ]

    class MixinB(ABC, metaclass=RegistryMeta):
        __tables__ = [
            _make_table(
                name="t2",
                sync=(
                    SyncSpec(
                        plan="daily",
                        stage=1,
                        symbols="all",
                        start="2020-01-01",
                        workers=4,
                    ),
                ),
            )
        ]

    snap = AutoRegistry.get().build()
    assert snap.sync_plan_stages["daily"] == [
        {
            "tables": ["t1", "t2"],
            "symbols": "all",
            "start_date": "2020-01-01",
            "end_date": None,
            "workers": 4,
            "force": False,
        }
    ]


def test_inconsistent_stage_reuse_raises():
    class MixinA(ABC, metaclass=RegistryMeta):
        __tables__ = [
            _make_table(
                name="t1",
                sync=(SyncSpec(plan="daily", stage=1, symbols="all", workers=4),),
            )
        ]

    class MixinB(ABC, metaclass=RegistryMeta):
        __tables__ = [
            _make_table(
                name="t2",
                sync=(SyncSpec(plan="daily", stage=1, symbols="indices", workers=4),),
            )
        ]

    with pytest.raises(RegistryError, match="不一致地复用"):
        AutoRegistry.get().build()


def test_api_methods_respect_api_expose_flag():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table(api_expose=False)]
        __operations__ = [OperationDef(method="internal_op", api_expose=False)]

    snap = AutoRegistry.get().build()
    assert "get_demo_table" not in snap.api_methods
    assert "internal_op" not in snap.api_methods


def test_legacy_operations_are_unioned_without_mixin_ownership():
    AutoRegistry.get().register_legacy_operations(
        [
            OperationDef(
                method="get_legacy_thing", route_category="auxiliary", skip_cache=False
            )
        ]
    )
    snap = AutoRegistry.get().build()
    assert "get_legacy_thing" in snap.api_methods
    assert snap.router_category["get_legacy_thing"] == ("auxiliary", {})


def test_legacy_operation_cannot_shadow_mixin_owned_method():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __operations__ = [OperationDef(method="shared_name")]

    with pytest.raises(RegistryError, match="已由 DemoMixin 注册"):
        AutoRegistry.get().register_legacy_operations(
            [OperationDef(method="shared_name")]
        )


def test_build_is_memoized_until_registration_changes():
    class DemoMixin(ABC, metaclass=RegistryMeta):
        __tables__ = [_make_table()]

    reg = AutoRegistry.get()
    snap1 = reg.build()
    snap2 = reg.build()
    assert snap1 is snap2

    reg.register_legacy_operations([OperationDef(method="get_another_thing")])
    snap3 = reg.build()
    assert snap3 is not snap1
    assert "get_another_thing" in snap3.api_methods
