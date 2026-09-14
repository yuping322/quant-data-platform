"""AutoRegistry — 从 TableDef/OperationDef + SourceSpec 派生路由、计划和兼容视图。

设计文档：docs/design/mixin_schema_unification_plan_20260730.md

依赖方向：schemas/base.py（零依赖）← 本文件 ← abstract_data_source.py（Mixin 用
RegistryMeta 作为 metaclass）← 各 adapter（用 SourceSpec 声明自身能力）。
本文件不 import abstract_data_source，避免循环依赖；SourceSpec.adapter_type
只在 TYPE_CHECKING 下引用具体类型。
"""

from __future__ import annotations

import ast
import inspect
import logging
import textwrap
import threading
from abc import ABCMeta
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from ..schemas.base import (
    CacheTable,
    OperationDef,
    RetrySpec,
    TableDef,
    table_def_to_cache_table,
)

if TYPE_CHECKING:
    from .abstract_data_source import AbstractDataSource

_RESULT_TYPE_NAMES = ("dataframe", "dict", "list", "datetime_index")

logger = logging.getLogger(__name__)


class RegistryError(Exception):
    """AutoRegistry 校验失败：缺失引用、重复注册、绑定到未实现的方法等。"""


@dataclass(frozen=True)
class SourceBinding:
    """一个数据源对某个 contract（表名或 operation 方法名）的支持声明。"""

    contract: str
    method: str = ""  # 空则从 contract 推导
    priority: int = 100  # 数值越小越优先
    role: Literal["primary", "backup"] = "primary"
    field_map: dict[str, str] | None = None
    timeout: float | None = None
    retry: RetrySpec | None = None


@dataclass(frozen=True)
class SourceSpec:
    name: str
    adapter_type: type[AbstractDataSource]
    bindings: tuple[SourceBinding, ...]
    disabled_env: str | None = None


@dataclass(frozen=True)
class RegistrySnapshot:
    """AutoRegistry.build() 的不可变输出，供 router.py/plans.py/data/__init__.py 消费。"""

    cache_tables: dict[str, CacheTable]
    router_category: dict[str, tuple[str, dict[str, Any]]]
    method_priority: dict[str, list[str]]
    method_source_strategy: dict[str, dict[str, Any]]
    retry_config: dict[str, dict[str, float]]
    timeout_overrides: dict[str, float]
    method_alias_table: dict[str, str]
    category_priority: dict[str, list[str]]
    api_methods: list[str]
    sync_plan_stages: dict[str, list[dict[str, Any]]]
    source_specs: dict[str, SourceSpec]
    source_factories: dict[str, Callable[[], Any]]


def _method_for_table(td: TableDef) -> str:
    """路由用的方法名：始终能推导出一个名字（哪怕 provider_method 是 None 语义）。"""
    if td.provider_method:
        return td.provider_method
    return f"get_{td.name}"


def _is_trivial_not_implemented(func: Any) -> bool:
    """判断一个直接定义在 adapter 类上的方法是否只是 `raise NotImplementedError(...)`。

    多个 adapter（baostock/efinance/tickflow 等）会显式 override 某些方法，
    整个函数体只有一条 raise 语句，用来在文档里标注"这个源不支持这张表"。
    这种方法在 `vars(cls)` 里能查到、语法上"直接实现"了，但语义上不是支持，
    不能被当成路由候选。用 AST 检查函数体，跳过 docstring，只允许恰好一条
    `raise NotImplementedError(...)` 语句时判定为"占位"。
    """
    try:
        source = inspect.getsource(func)
    except (OSError, TypeError):
        return False
    try:
        tree = ast.parse(textwrap.dedent(source))
    except SyntaxError:
        return False
    if not tree.body or not isinstance(tree.body[0], ast.FunctionDef):
        return False
    body = tree.body[0].body
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
    ):
        body = body[1:]  # 跳过 docstring
    if len(body) != 1:
        return False
    stmt = body[0]
    if not isinstance(stmt, ast.Raise) or stmt.exc is None:
        return False
    exc = stmt.exc
    call_func = exc.func if isinstance(exc, ast.Call) else exc
    return isinstance(call_func, ast.Name) and call_func.id == "NotImplementedError"


def _fetcher_method_for_table(td: TableDef) -> str | None:
    """喂给 CacheTable.provider_method / fetcher._auto_handler 的方法名。

    provider_method is None 时显式返回 None（该表只能走自定义 fetch handler），
    即便 Mixin 里恰好存在同名方法（用于路由）也不代表有标准 auto-handler。
    """
    if td.provider_method is None:
        return None
    return _method_for_table(td)


class AutoRegistry:
    """全局单例：收集 Mixin 的 TableDef/OperationDef 和 adapter 的 SourceSpec。"""

    _instance: ClassVar[AutoRegistry | None] = None
    _instance_lock: ClassVar[threading.Lock] = threading.Lock()

    def __init__(self) -> None:
        self._tables: dict[str, TableDef] = {}
        self._table_owner: dict[str, str] = {}
        self._operations: dict[str, OperationDef] = {}
        self._operation_owner: dict[str, str] = {}
        self._sources: dict[str, SourceSpec] = {}
        self._factories: dict[str, Callable[[], Any]] = {}
        self._build_lock = threading.Lock()
        self._snapshot: RegistrySnapshot | None = None

    @classmethod
    def get(cls) -> AutoRegistry:
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_for_test(cls) -> AutoRegistry:
        """仅供测试使用：重置单例，避免测试间相互污染。"""
        with cls._instance_lock:
            cls._instance = cls()
        return cls._instance

    # ------------------------------------------------------------------
    # 注册（Mixin 类定义时 / adapter discovery 时调用）
    # ------------------------------------------------------------------

    def register_mixin(
        self,
        mixin_cls: type,
        tables: Sequence[TableDef],
        operations: Sequence[OperationDef],
    ) -> None:
        self._snapshot = None
        for td in tables:
            if td.name in self._tables:
                owner = self._table_owner[td.name]
                msg = f"表 {td.name!r} 已由 {owner} 注册，{mixin_cls.__name__} 不能重复注册"
                raise RegistryError(msg)
            self._tables[td.name] = td
            self._table_owner[td.name] = mixin_cls.__name__
        for op in operations:
            if op.method in self._operations:
                owner = self._operation_owner[op.method]
                msg = (
                    f"operation {op.method!r} 已由 {owner} 注册，"
                    f"{mixin_cls.__name__} 不能重复注册"
                )
                raise RegistryError(msg)
            self._operations[op.method] = op
            self._operation_owner[op.method] = mixin_cls.__name__

    def register_source(self, spec: SourceSpec, factory: Callable[[], Any]) -> None:
        self._snapshot = None
        if spec.name in self._sources:
            msg = f"数据源 {spec.name!r} 重复注册"
            raise RegistryError(msg)
        self._sources[spec.name] = spec
        self._factories[spec.name] = factory

    def register_legacy_operations(self, operations: Sequence[OperationDef]) -> None:
        """登记没有 Mixin 归属、但历史上确实暴露在 router/API 里的方法。

        少数方法（如 get_dividend_plan/get_stock_comment）直接写在
        AbstractDataSource 类体里而不在任何 Mixin 抽象接口中，还有个别方法
        （如 get_sector_fund_flow）只在个别 adapter 上临时实现、从未进入过任何
        接口定义。这些不能伪造 Mixin 归属，用这个入口显式登记，而不是让它们
        在迁移后静默消失。
        """
        self._snapshot = None
        for op in operations:
            if op.method in self._operations:
                owner = self._operation_owner[op.method]
                msg = (
                    f"operation {op.method!r} 已由 {owner} 注册，不能重复登记为 legacy"
                )
                raise RegistryError(msg)
            self._operations[op.method] = op
            self._operation_owner[op.method] = "<legacy>"

    # ------------------------------------------------------------------
    # 构建
    # ------------------------------------------------------------------

    def build(self, *, force: bool = False) -> RegistrySnapshot:
        with self._build_lock:
            if self._snapshot is not None and not force:
                return self._snapshot
            self._snapshot = self._do_build()
            return self._snapshot

    def _do_build(self) -> RegistrySnapshot:
        self._validate_tables()
        self._validate_bindings()

        cache_tables = self._build_cache_tables()
        router_category = self._build_router_category()
        method_priority, method_source_strategy = self._build_method_priority()
        retry_config = self._build_retry_config()
        timeout_overrides = self._build_timeout_overrides()
        method_alias_table = self._build_alias_table()
        category_priority = self._build_category_priority()
        api_methods = self._build_api_methods()
        sync_plan_stages = self._build_sync_plan_stages()

        return RegistrySnapshot(
            cache_tables=cache_tables,
            router_category=router_category,
            method_priority=method_priority,
            method_source_strategy=method_source_strategy,
            retry_config=retry_config,
            timeout_overrides=timeout_overrides,
            method_alias_table=method_alias_table,
            category_priority=category_priority,
            api_methods=api_methods,
            sync_plan_stages=sync_plan_stages,
            source_specs=dict(self._sources),
            source_factories=dict(self._factories),
        )

    # ---- validation ----

    def _validate_tables(self) -> None:
        table_methods: dict[str, str] = {}
        for name, td in self._tables.items():
            missing_pk = [c for c in td.primary_key if c not in td.schema]
            if missing_pk:
                msg = f"表 {name!r} 主键 {missing_pk} 不在 schema 中"
                raise RegistryError(msg)
            if td.partition_by is not None and td.partition_by not in td.schema:
                msg = f"表 {name!r} partition_by={td.partition_by!r} 不在 schema 中"
                raise RegistryError(msg)
            if td.flatten_fields is not None:
                missing_flat = [c for c in td.flatten_fields if c not in td.schema]
                if missing_flat:
                    # 迁移前既有的数据不一致（如 industry 表 schema 早已改名为
                    # industry_l1/l2/l3，flatten_fields 未同步更新）：不静默吞掉，
                    # 但也不因为一张表的历史遗留问题挡住整个 registry 构建；
                    # 是否修正交给数据/因子负责人评估，这里只如实暴露。
                    logger.warning(
                        "表 %r flatten_fields %s 不在 schema 中（迁移前既有问题，"
                        "未在本次迁移中修正）",
                        name,
                        missing_flat,
                    )
            method = _method_for_table(td)
            table_methods[method] = name
            for alias in td.aliases:
                table_methods[alias] = name

        for method in self._operations:
            if method in table_methods:
                msg = (
                    f"operation {method!r} 与表 {table_methods[method]!r} 的方法名冲突"
                )
                raise RegistryError(msg)

    def _validate_bindings(self) -> None:
        contract_names = set(self._tables.keys()) | set(self._operations.keys())
        seen: dict[tuple[str, str], str] = {}
        for source_name, spec in self._sources.items():
            for binding in spec.bindings:
                if binding.contract not in contract_names:
                    msg = (
                        f"数据源 {source_name!r} 绑定了未知 contract "
                        f"{binding.contract!r}（既不是表名也不是 operation 方法名）"
                    )
                    raise RegistryError(msg)
                key = (source_name, binding.contract)
                if key in seen:
                    msg = (
                        f"数据源 {source_name!r} 对 contract {binding.contract!r} "
                        f"重复绑定"
                    )
                    raise RegistryError(msg)
                seen[key] = binding.contract

                method = self._resolve_binding_method(binding)
                impl = vars(spec.adapter_type).get(method)
                if impl is None:
                    msg = (
                        f"数据源 {source_name!r} 声明支持 {binding.contract!r}"
                        f"（方法 {method!r}），但 {spec.adapter_type.__name__} "
                        f"没有直接实现该方法（可能只是继承了默认的 "
                        f"NotImplementedError 占位）"
                    )
                    raise RegistryError(msg)
                if _is_trivial_not_implemented(impl):
                    msg = (
                        f"数据源 {source_name!r} 声明支持 {binding.contract!r}"
                        f"（方法 {method!r}），但 {spec.adapter_type.__name__}."
                        f"{method} 的实现只是显式 raise NotImplementedError，"
                        f"不是真正支持"
                    )
                    raise RegistryError(msg)

    def _resolve_binding_method(self, binding: SourceBinding) -> str:
        if binding.method:
            return binding.method
        if binding.contract in self._tables:
            return _method_for_table(self._tables[binding.contract])
        return binding.contract

    # ---- derivation ----

    def _build_cache_tables(self) -> dict[str, CacheTable]:
        return {
            name: table_def_to_cache_table(td, _fetcher_method_for_table(td))
            for name, td in self._tables.items()
        }

    def _extra_dict(self, result_type: str, *, skip_cache: bool) -> dict[str, Any]:
        extra: dict[str, Any] = {}
        if result_type != "dataframe":
            extra["_result_type"] = result_type
        if skip_cache:
            extra["_skip_cache"] = True
        return extra

    def _build_router_category(self) -> dict[str, tuple[str, dict[str, Any]]]:
        result: dict[str, tuple[str, dict[str, Any]]] = {}
        for td in self._tables.values():
            if not td.route_category:
                continue
            extra = self._extra_dict(td.result_type, skip_cache=td.skip_cache)
            method = _method_for_table(td)
            result[method] = (td.route_category, extra)
            for alias in td.aliases:
                result[alias] = (td.route_category, extra)
        for op in self._operations.values():
            if op.route_category is None:
                continue
            extra = self._extra_dict(op.result_type, skip_cache=op.skip_cache)
            result[op.method] = (op.route_category, extra)
        return result

    def _iter_binding_groups(self) -> dict[str, list[tuple[SourceBinding, str]]]:
        """contract(表名/operation方法名) -> [(binding, source_name), ...]"""
        groups: dict[str, list[tuple[SourceBinding, str]]] = {}
        for source_name, spec in self._sources.items():
            for binding in spec.bindings:
                groups.setdefault(binding.contract, []).append((binding, source_name))
        return groups

    def _build_method_priority(
        self,
    ) -> tuple[dict[str, list[str]], dict[str, dict[str, Any]]]:
        groups = self._iter_binding_groups()
        method_priority: dict[str, list[str]] = {}
        method_source_strategy: dict[str, dict[str, Any]] = {}

        for contract, entries in groups.items():
            method = self._contract_route_method(contract)
            ordered = sorted(entries, key=lambda e: (e[0].priority, e[1]))
            method_priority[method] = [name for _b, name in ordered]

            primary = [name for b, name in ordered if b.role == "primary"]
            backup = [name for b, name in ordered if b.role == "backup"]
            method_source_strategy[method] = {
                "primary": primary,
                "backup": backup,
                "degrade_gracefully": True,
            }
        return method_priority, method_source_strategy

    def _contract_route_method(self, contract: str) -> str:
        if contract in self._tables:
            return _method_for_table(self._tables[contract])
        return contract

    def _build_retry_config(self) -> dict[str, dict[str, float]]:
        result: dict[str, dict[str, float]] = {}
        for td in self._tables.values():
            if td.retry is None:
                continue
            result[_method_for_table(td)] = td.retry.as_dict()
        for op in self._operations.values():
            if op.retry is None:
                continue
            result[op.method] = op.retry.as_dict()
        return result

    def _build_timeout_overrides(self) -> dict[str, float]:
        result: dict[str, float] = {}
        for td in self._tables.values():
            if td.timeout is None:
                continue
            result[_method_for_table(td)] = td.timeout
        for op in self._operations.values():
            if op.timeout is None:
                continue
            result[op.method] = op.timeout
        return result

    def _build_alias_table(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for td in self._tables.values():
            for alias in td.aliases:
                result[alias] = td.name
        return result

    def _build_category_priority(self) -> dict[str, list[str]]:
        """category -> 该 category 下所有 binding 按 priority 排序后的去重源列表。

        用作 _DEFAULT_PRIORITY 的等价物（AutoDataSource 无 _METHOD_PRIORITY/
        _METHOD_SOURCE_STRATEGY 命中时的兜底）。
        """
        by_category: dict[str, list[tuple[int, str, str]]] = {}
        for source_name, spec in self._sources.items():
            for binding in spec.bindings:
                category = self._contract_category(binding.contract)
                if category is None:
                    continue
                by_category.setdefault(category, []).append(
                    (binding.priority, source_name, binding.contract)
                )
        result: dict[str, list[str]] = {}
        for category, entries in by_category.items():
            ordered = sorted(entries)
            seen: set[str] = set()
            sources: list[str] = []
            for _prio, source_name, _contract in ordered:
                if source_name not in seen:
                    seen.add(source_name)
                    sources.append(source_name)
            result[category] = sources
        return result

    def _contract_category(self, contract: str) -> str | None:
        td = self._tables.get(contract)
        if td is not None:
            return td.route_category or None
        op = self._operations.get(contract)
        if op is not None:
            return op.route_category
        return None

    def _build_api_methods(self) -> list[str]:
        methods: set[str] = set()
        for td in self._tables.values():
            if td.api_expose:
                methods.add(_method_for_table(td))
                methods.update(td.aliases)
        for op in self._operations.values():
            if op.api_expose:
                methods.add(op.method)
        return sorted(methods)

    def _build_sync_plan_stages(self) -> dict[str, list[dict[str, Any]]]:
        """plan -> 按 stage 序号排序、合并的 DownloadStage 等价 dict 列表。

        同一 (plan, stage) 下的多张表合并进同一个 stage dict（tables 列表拼接），
        与手写 plans.py 里"同 stage 多表"的写法保持一致。stage 内 symbols/start/
        end/workers/force 必须一致，否则说明同一 stage 号被不一致地复用，直接报错。
        """
        raw: dict[str, dict[int, dict[str, Any]]] = {}
        for td in self._tables.values():
            for spec in td.sync:
                stage_map = raw.setdefault(spec.plan, {})
                existing = stage_map.get(spec.stage)
                fields = {
                    "symbols": spec.symbols,
                    "start_date": spec.start,
                    "end_date": spec.end,
                    "workers": spec.workers,
                    "force": spec.force,
                }
                if existing is None:
                    stage_map[spec.stage] = {"tables": [td.name], **fields}
                else:
                    for key, value in fields.items():
                        if existing[key] != value:
                            msg = (
                                f"plan={spec.plan!r} stage={spec.stage} 被不一致地复用："
                                f"{key} 既有 {existing[key]!r} 又有 {value!r}"
                                f"（表 {td.name!r}）"
                            )
                            raise RegistryError(msg)
                    existing["tables"].append(td.name)

        result: dict[str, list[dict[str, Any]]] = {}
        for plan, stage_map in raw.items():
            result[plan] = [stage_map[k] for k in sorted(stage_map.keys())]
        return result


class RegistryMeta(ABCMeta):
    """Mixin 的元类：捕获类体里的 __tables__/__operations__ 并注册到 AutoRegistry。"""

    def __init__(cls, name: str, bases: tuple[type, ...], namespace: dict[str, Any]):
        super().__init__(name, bases, namespace)
        tables = namespace.get("__tables__")
        operations = namespace.get("__operations__")
        if tables is not None or operations is not None:
            AutoRegistry.get().register_mixin(cls, tables or (), operations or ())
