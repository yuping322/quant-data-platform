"""多源路由器（带缓存）

实现 AutoDataSource，根据数据类型自动选择最优数据源。
支持按优先级依次尝试，首个成功返回数据的源被使用。

核心特性：
- 方法级优先级配置
- 重试机制（指数退避）
- Circuit Breaker（连续失败3次后暂停60秒）
- 错误分类（可重试 vs API错误）
- 内存缓存（TTL + warm 预热接口）
"""

from __future__ import annotations

import atexit
import functools
import logging
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from enum import Enum
from typing import Any

import pandas as pd

from ..core.cache.memory import DataCache, make_cache_key
from ..schemas.base import OperationDef, RetrySpec
from ._error import RETRYABLE_EXCEPTIONS
from ._registry import AutoRegistry
from .abstract_data_source import (
    AbstractDataSource,
    DataSourceContext,
)
from .adapter_discovery import discover_adapters
from .field_merge import FieldMergeEngine, MergeCache, MergeResult
from .merge_configs import get_merge_config

logger = logging.getLogger(__name__)

# 直接写在 AbstractDataSource 类体里、不属于任何 Mixin 抽象接口的方法
# （get_dividend_plan/get_stock_comment/get_technical_ranking/get_fund_share/
# get_stock_list），以及只在个别 adapter 上临时实现、从未进入过任何接口定义
# 的方法（is_available/get_sector_fund_flow/get_stock_hk_daily）。这些没有
# Mixin 归属，无法通过 RegistryMeta 自动注册，在这里显式登记一次。
_LEGACY_OPERATIONS = (
    OperationDef(method="get_dividend_plan", route_category="financials", skip_cache=False),
    OperationDef(method="get_stock_comment", route_category="auxiliary", skip_cache=False),
    OperationDef(
        method="get_technical_ranking", route_category="auxiliary", skip_cache=False
    ),
    OperationDef(
        method="get_fund_share",
        route_category="funds",
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
        skip_cache=False,
        api_expose=False,
    ),
    OperationDef(
        method="get_stock_list",
        route_category="auxiliary",
        result_type="list",
        skip_cache=False,
        api_expose=False,
    ),
    OperationDef(method="is_available", route_category=None, skip_cache=False),
    OperationDef(method="get_sector_fund_flow", route_category=None, skip_cache=False),
    OperationDef(method="get_stock_hk_daily", route_category=None, skip_cache=False),
)

def _os_environ_truthy(env_var: str) -> bool:
    import os as _os

    return _os.environ.get(env_var, "").lower() in ("1", "true", "yes")


_legacy_ops_registered = False


def _ensure_legacy_operations_registered() -> None:
    global _legacy_ops_registered
    if _legacy_ops_registered:
        return
    AutoRegistry.get().register_legacy_operations(_LEGACY_OPERATIONS)
    _legacy_ops_registered = True


_RESULT_TYPE_MAP: dict[str, type] = {
    "dataframe": pd.DataFrame,
    "dict": dict,
    "list": list,
    "datetime_index": pd.DatetimeIndex,
}


def _resolve_router_category(
    router_category: dict[str, tuple[str, dict]],
) -> dict[str, tuple]:
    resolved = {}
    for method, (category, extra) in router_category.items():
        e = dict(extra)
        if "_result_type" in e:
            e["_result_type"] = _RESULT_TYPE_MAP[e["_result_type"]]
        resolved[method] = (category, e)
    return resolved

import os as _os

_SOURCE_CALL_TIMEOUT = float(_os.environ.get("ANALYSIS_SOURCE_CALL_TIMEOUT", "8.0"))
_INFLIGHT_RETRY_DELAY = 0.5
_INFLIGHT_MAX_WAIT = 30.0
del _os


def set_default_timeout(seconds: float) -> None:
    """Set the default per-source-call timeout for all subsequent operations."""
    global _SOURCE_CALL_TIMEOUT
    _SOURCE_CALL_TIMEOUT = max(1.0, seconds)


def get_default_timeout() -> float:
    """Get the current default per-source-call timeout."""
    return _SOURCE_CALL_TIMEOUT


# _SOURCE_CALL_TIMEOUT_OVERRIDES / _RETRY_CONFIG / _ROUTER_CATEGORY / _METHOD_ALIAS_TABLE
# 全部只从 Mixin 的 TableDef/OperationDef 派生（不依赖任何 adapter 的
# SourceSpec），所以可以在模块导入时就 eager 求值 —— 这跟以前手写 dict
# literal 的求值时机完全一致，不会提前触发 adapter 的重型 import。
# _METHOD_PRIORITY / _METHOD_SOURCE_STRATEGY / _DEFAULT_PRIORITY 需要
# adapter 的 SourceBinding 数据，改为懒加载（见 _ensure_routing_initialized），
# 保持"只有真正构造 AutoDataSource 时才 import adapter 模块"这条既有约束
# （akshare 的 py_mini_racer patch 等重型/易崩溃初始化不能被提前触发）。
_ensure_legacy_operations_registered()
_EAGER_SNAPSHOT = AutoRegistry.get().build()

# Per-method timeout overrides (seconds).
_SOURCE_CALL_TIMEOUT_OVERRIDES: dict[str, float] = _EAGER_SNAPSHOT.timeout_overrides


class ErrorType(Enum):
    RETRYABLE = "retryable"
    API_ERROR = "api_error"
    FATAL = "fatal"


API_ERROR_EXCEPTIONS = (KeyError, ValueError, TypeError, IndexError)


# 消息级瞬态错误特征：部分数据源抛通用 Exception 但携带可重试的错误信息
_RETRYABLE_MSG_SIGNALS = (
    "rate limit",
    "timeout",
    "timed out",
    "connection",
    "temporarily",
    "too many requests",
    "429",
    "502",
    "503",
    "504",
    "频率超限",
    "超时",
    "连接",
    "重试",
)


def classify_error(e: Exception) -> ErrorType:
    if isinstance(e, RETRYABLE_EXCEPTIONS):
        return ErrorType.RETRYABLE
    msg = str(e).lower()
    if any(sig in msg for sig in _RETRYABLE_MSG_SIGNALS):
        return ErrorType.RETRYABLE
    if isinstance(e, API_ERROR_EXCEPTIONS):
        return ErrorType.API_ERROR
    return ErrorType.FATAL


class CircuitBreaker:
    failure_threshold = 3
    recovery_timeout = 60.0

    def __init__(self):
        self._failures: dict[str, int] = defaultdict(int)
        self._last_failure: dict[str, float] = {}

    def is_open(self, source: str) -> bool:
        if self._failures[source] < self.failure_threshold:
            return False
        elapsed = time.time() - self._last_failure.get(source, 0)
        if elapsed > self.recovery_timeout:
            self._failures[source] = 0
            return False
        return True

    def record_success(self, source: str):
        self._failures[source] = 0

    def record_failure(self, source: str):
        self._failures[source] += 1
        self._last_failure[source] = time.time()


# "_default" 不是一个真实方法名，是 get_retry_config() 未命中时的兜底，不属于
# 任何 TableDef/OperationDef 契约，AutoRegistry 派生结果里不会有这个 key。
_RETRY_CONFIG: dict[str, dict] = {
    **_EAGER_SNAPSHOT.retry_config,
    "_default": {"max_retries": 2, "backoff": 1.0, "backoff_factor": 2.0},
}


def get_retry_config(func_name: str) -> dict:
    return _RETRY_CONFIG.get(func_name, _RETRY_CONFIG["_default"])


# _DEFAULT_PRIORITY / _METHOD_PRIORITY / _METHOD_SOURCE_STRATEGY 需要
# adapter 的 SourceBinding 数据（哪些源支持哪个方法、优先级、primary/backup），
# 只有真正构造 AutoDataSource 时才需要，也只有那时才应该触发 adapter 模块的
# import（akshare 的 py_mini_racer patch 等重型/易崩溃初始化不能被提前触发）。
# 用空 dict 占位，实际内容由 _ensure_routing_initialized() 懒加载填充。
_DEFAULT_PRIORITY: dict[str, list[str]] = {}
_METHOD_PRIORITY: dict[str, list[str]] = {}
_METHOD_SOURCE_STRATEGY: dict[str, dict] = {}

_routing_initialized = False
_routing_init_lock = threading.Lock()


def _ensure_routing_initialized() -> None:
    """触发 adapter discovery + AutoRegistry 重新 build，填充上面三个 dict。

    必须在第一次真正需要按 source 路由之前调用（AutoDataSource.__init__），
    不能在模块导入时调用——否则会让 `import router` 提前拉起全部 adapter，
    这跟以前"只有构造 AutoDataSource 才 import adapter"的懒加载语义不一致。

    main 分支上曾手工给 _METHOD_PRIORITY 补过一批"R3 漂移"条目（原本只靠
    _DEFAULT_PRIORITY[category] 隐式兜底、从未在 _METHOD_PRIORITY 显式出现
    的方法）。这些方法在 AutoRegistry 里只要有对应的 SourceBinding 就会被
    snapshot.method_priority 自动收录，没有 binding 的会走 category_priority
    兜底——跟手工补丁想解决的问题是同一件事，AutoRegistry 从设计上就不会
    再有"注册了 category 但漏了具体方法"这类静默 drift，因此手工补丁在这里
    不需要保留（已用 test_adapter_discovery.py::
    test_method_priority_matches_live_resolution_order 验证覆盖不变）。
    """
    global _routing_initialized, _DEFAULT_PRIORITY, _METHOD_PRIORITY
    global _METHOD_SOURCE_STRATEGY
    if _routing_initialized:
        return
    with _routing_init_lock:
        if _routing_initialized:
            return
        discover_adapters()
        snapshot = AutoRegistry.get().build()
        _DEFAULT_PRIORITY = snapshot.category_priority
        _METHOD_PRIORITY = snapshot.method_priority
        _METHOD_SOURCE_STRATEGY = snapshot.method_source_strategy
        _routing_initialized = True


# Secondary table mapping: methods that share a table but have different provider_method
_METHOD_ALIAS_TABLE: dict[str, str] = _EAGER_SNAPSHOT.method_alias_table

_ROUTER_CATEGORY: dict[str, tuple] = _resolve_router_category(
    _EAGER_SNAPSHOT.router_category
)

# Track primary source failure rates for monitoring
_PRIMARY_FAILURE_COUNTS: dict[str, int] = {}
_PRIMARY_SUCCESS_COUNTS: dict[str, int] = {}
_PRIMARY_HEALTH_MAX_KEYS = 2048


_health_lock = threading.Lock()


def _trim_primary_health_counters() -> None:
    """Prevent unbounded growth of process-global health dicts."""
    with _health_lock:
        for store in (_PRIMARY_FAILURE_COUNTS, _PRIMARY_SUCCESS_COUNTS):
            if len(store) <= _PRIMARY_HEALTH_MAX_KEYS:
                continue
            drop = len(store) - _PRIMARY_HEALTH_MAX_KEYS // 2
            for k in list(store.keys())[:drop]:
                store.pop(k, None)


def _record_source_outcome(method_name: str, source_name: str, success: bool):
    """Record whether a primary source succeeded or failed for a method."""
    key = f"{method_name}:{source_name}"
    with _health_lock:
        if success:
            _PRIMARY_SUCCESS_COUNTS[key] = _PRIMARY_SUCCESS_COUNTS.get(key, 0) + 1
        else:
            _PRIMARY_FAILURE_COUNTS[key] = _PRIMARY_FAILURE_COUNTS.get(key, 0) + 1
    _trim_primary_health_counters()


def get_source_health(method_name: str) -> dict[str, dict]:
    """Return source health summary for a method. Used by trust matrix."""
    health = {}
    for key in set(
        list(_PRIMARY_SUCCESS_COUNTS.keys()) + list(_PRIMARY_FAILURE_COUNTS.keys())
    ):
        if not key.startswith(f"{method_name}:"):
            continue
        src = key.split(":", 1)[1]
        succ = _PRIMARY_SUCCESS_COUNTS.get(key, 0)
        fail = _PRIMARY_FAILURE_COUNTS.get(key, 0)
        total = succ + fail
        health[src] = {
            "success": succ,
            "failure": fail,
            "rate": succ / total if total > 0 else 1.0,
        }
    return health


class AutoDataSource(AbstractDataSource):
    _shared_call_pool: ThreadPoolExecutor | None = None

    @classmethod
    def _get_call_pool(cls) -> ThreadPoolExecutor:
        if cls._shared_call_pool is None:
            cls._shared_call_pool = ThreadPoolExecutor(
                max_workers=32, thread_name_prefix="source_call"
            )
        return cls._shared_call_pool

    @classmethod
    def _shutdown_call_pool(cls):
        """wait=False + cancel_futures=True：不能像 daemon 线程那样指望被进程
        退出直接杀掉——worker 卡在无法强制终止的运行中调用时，wait=True 会
        阻塞进程退出直到它跑完（unbounded 网络调用可能永不返回）。此处只丢弃
        排队中尚未开始的任务，不等待已在跑的 worker。"""
        if cls._shared_call_pool is not None:
            cls._shared_call_pool.shutdown(wait=False, cancel_futures=True)
            cls._shared_call_pool = None

    def __init__(
        self,
        priority: dict[str, list[str]] | None = None,
        cache_ttl: int = 7200,
        merge_mode: bool = False,
        merge_cache_ttl: int = 300,
    ):
        _ensure_routing_initialized()
        self._priority = priority or _DEFAULT_PRIORITY
        self._sources: dict[str, AbstractDataSource] = {}
        self._circuit_breaker = CircuitBreaker()
        self._init_errors = {}
        self._cache = DataCache(max_items=10000, ttl_seconds=cache_ttl)
        self._first_working_source: dict[tuple, str] = {}
        self._in_flight_lock = threading.Lock()
        self._in_flight: dict[str, tuple] = {}
        self._merge_mode = merge_mode
        self._merge_cache = MergeCache(ttl_seconds=merge_cache_ttl)
        self._init_sources()

    def is_available(self) -> bool:
        """检查至少一个数据源是否可用"""
        return any(
            src.is_available()
            for src in self._sources.values()
            if hasattr(src, "is_available")
        )

    def set_merge_mode(self, enabled: bool = True, strategy: str | None = None) -> None:
        """设置字段级合并模式（运行时生效）。

        可在 DataFetcher 启动后调用，自动影响后续所有 get_* 调用。

        Args:
            enabled: 是否启用 merge 模式。默认 True。
            strategy: 合并策略。"prefer_trust"（默认）或 "cross_validate"。
                      "cross_validate" 等价于每次调用传入 merge="strict"。
        """
        self._merge_mode = enabled

    def warm(self, entries: dict[str, Any]) -> None:
        """批量预热缓存

        Args:
            entries: Dict[cache_key, data]，由 Dataset.to_cache_entries() 生成
        """
        count = 0
        for key, data in entries.items():
            if data is not None:
                if isinstance(data, pd.DataFrame) and data.empty:
                    continue
                self._cache.put(key, data)
                count += 1
        logger.info("Warmed %d cache entries", count)

    def invalidate_cache(self, key: str | None = None) -> int:
        """清除缓存"""
        self._first_working_source.clear()
        return self._cache.invalidate(key)

    def _init_sources(self):
        _ensure_routing_initialized()
        all_sources = set()
        for sources in self._priority.values():
            all_sources.update(sources)
        for method_sources in _METHOD_PRIORITY.values():
            all_sources.update(method_sources)
        for strategy in _METHOD_SOURCE_STRATEGY.values():
            all_sources.update(strategy.get("primary", []))
            all_sources.update(strategy.get("backup", []))

        snapshot = AutoRegistry.get().build()
        import os as _os

        allowed_raw = _os.environ.get("QDATA_ALLOWED_SOURCES", "").strip()
        allowed_sources = (
            {s.strip().lower() for s in allowed_raw.split(",") if s.strip()}
            if allowed_raw
            else None
        )

        for source_name in all_sources:
            if allowed_sources is not None and source_name.lower() not in allowed_sources:
                logger.info(
                    "%s adapter skipped by QDATA_ALLOWED_SOURCES=%s",
                    source_name,
                    allowed_raw,
                )
                continue
            try:
                spec = snapshot.source_specs.get(source_name)
                if spec is not None:
                    if spec.disabled_env and _os_environ_truthy(spec.disabled_env):
                        logger.info(
                            "%s adapter disabled by %s env", source_name, spec.disabled_env
                        )
                        continue
                    self._sources[source_name] = snapshot.source_factories[
                        source_name
                    ]()

            except Exception as e:
                logger.warning("Failed to initialize %s: %s", source_name, e)
                self._init_errors[source_name] = str(e)

        # Always initialize storage source for local-first read + auto-save
        try:
            from qdata.schemas import TABLES

            from .storage import StorageDataSource

            self._sources["storage"] = StorageDataSource(table_registry=TABLES)
            # Build method→table(s) mapping; one method may map to multiple tables (e.g., get_financial → 3 tables)
            _method_to_table_raw: dict[str, list[str]] = {}
            for _name, _t in TABLES.list_all().items():
                if _t is not None and _t.provider_method:
                    _method_to_table_raw.setdefault(_t.provider_method, []).append(
                        _name
                    )
            # Single table → str, multiple tables → list (skip auto-save for ambiguous case)
            self._method_to_table: dict[str, Any] = {}
            for _method, _tables in _method_to_table_raw.items():
                self._method_to_table[_method] = (
                    _tables[0] if len(_tables) == 1 else _tables
                )
        except Exception as e:
            logger.warning("Failed to initialize storage source: %s", e)
            self._method_to_table = {}

    @property
    def init_errors(self):
        return self._init_errors

    def _get_sources_for_method(self, method_name: str, data_type: str) -> list[str]:
        # Use explicit strategy if defined
        strategy = _METHOD_SOURCE_STRATEGY.get(method_name)
        if strategy:
            primary = [s for s in strategy.get("primary", []) if s in self._sources]
            backup = [
                s
                for s in strategy.get("backup", [])
                if s in self._sources and s not in primary
            ]
            return primary + backup

        # Fall back to priority list, filtered to initialized sources
        if method_name in _METHOD_PRIORITY:
            candidates = [s for s in _METHOD_PRIORITY[method_name] if s in self._sources]
            if candidates:
                return candidates
        cat_sources = self._priority.get(data_type)
        if cat_sources:
            candidates = [s for s in cat_sources if s in self._sources]
            if candidates:
                return candidates
        return [s for s in self._sources if s != "storage"]

    def _is_valid_result(self, result: Any) -> bool:
        if result is None:
            return False
        if isinstance(result, pd.DataFrame):
            return not result.empty
        if isinstance(result, list):
            return len(result) > 0
        if isinstance(result, dict):
            if len(result) == 0:
                return False
            if all(isinstance(v, pd.DataFrame) and v.empty for v in result.values()):
                return False
            return True
        return True

    def _empty_result(self, result_type: Any):
        """Return canonical empty value for the declared _result_type.

        Convention: DataFrame -> empty DataFrame; list -> []; dict -> {};
        otherwise None. Call sites should set ``_result_type`` on routed methods
        so empties stay consistent with success-path return types.
        """
        if result_type is pd.DataFrame:
            return pd.DataFrame()
        if result_type is list:
            return []
        if result_type is dict:
            return {}
        return None

    def _try_sources(self, data_type: str, func_name: str, *args, **kwargs):
        skip_cache = kwargs.pop("_skip_cache", False)

        if not skip_cache:
            cache_key = make_cache_key(func_name, *args, **kwargs)
            cached = self._cache.get(cache_key)
            if cached is not None:
                return cached

            event = self._register_inflight(cache_key)
            if event is None:
                self._wait_inflight(cache_key)
                cached = self._cache.get(cache_key)
                if cached is not None:
                    return cached
                result_type = kwargs.get("_result_type", pd.DataFrame)
                return self._empty_result(result_type)
        else:
            cache_key = None
            event = None

        t_start = time.time()
        try:
            sources = self._get_sources_for_method(func_name, data_type)
            retry_config = get_retry_config(func_name)
            max_retries = retry_config["max_retries"]
            backoff = retry_config["backoff"]
            backoff_factor = retry_config["backoff_factor"]
            kwargs = kwargs.copy()
            result_type = kwargs.pop("_result_type", pd.DataFrame)

            # Identify primary sources from strategy
            strategy = _METHOD_SOURCE_STRATEGY.get(func_name, {})
            primary_sources = set(
                strategy.get("primary", sources[:1] if sources else [])
            )

            # Always try local storage first (read-through cache)
            if "storage" in self._sources:
                result = self._try_single_source(
                    "storage",
                    func_name,
                    max_retries,
                    backoff,
                    backoff_factor,
                    *args,
                    **kwargs,
                )
                if result is not None and self._is_valid_result(result):
                    _record_source_outcome(func_name, "storage", True)
                    if cache_key is not None:
                        self._cache.put(
                            cache_key,
                            result.copy()
                            if isinstance(result, pd.DataFrame)
                            else result,
                        )
                        self._populate_individual_caches(
                            func_name, result, args, kwargs
                        )
                    elapsed = time.time() - t_start
                    if elapsed > 0.5:
                        logger.info(f"{func_name}: storage hit (%.1fs)", elapsed)
                    return result
            fast_source = self._first_working_source.get((data_type, func_name))
            if fast_source is not None and fast_source in sources:
                if not self._circuit_breaker.is_open(fast_source):
                    result = self._try_single_source(
                        fast_source,
                        func_name,
                        max_retries,
                        backoff,
                        backoff_factor,
                        *args,
                        **kwargs,
                    )
                    if result is not None and self._is_valid_result(result):
                        _record_source_outcome(func_name, fast_source, True)
                        if cache_key is not None:
                            self._cache.put(
                                cache_key,
                                result.copy()
                                if isinstance(result, pd.DataFrame)
                                else result,
                            )
                            self._populate_individual_caches(
                                func_name, result, args, kwargs
                            )
                        elapsed = time.time() - t_start
                        logger.info(f"{func_name}: {fast_source} hit (%.1fs)", elapsed)
                        return result
                    _record_source_outcome(func_name, fast_source, False)
                    del self._first_working_source[(data_type, func_name)]

            for source_name in sources:
                if source_name == fast_source:
                    continue
                if self._circuit_breaker.is_open(source_name):
                    logger.debug(f"{source_name} circuit breaker open, skipping")
                    continue

                is_primary = source_name in primary_sources
                logger.info(f"{func_name}: trying {source_name}...")
                result = self._try_single_source(
                    source_name,
                    func_name,
                    max_retries,
                    backoff,
                    backoff_factor,
                    *args,
                    **kwargs,
                )
                if result is not None and self._is_valid_result(result):
                    _record_source_outcome(func_name, source_name, True)
                    if not is_primary:
                        degrade = strategy.get("degrade_gracefully", True)
                        level = logger.debug if degrade else logger.warning
                        level(
                            f"{func_name}: primary sources {primary_sources} failed, "
                            f"using backup '{source_name}'"
                        )
                    self._first_working_source[(data_type, func_name)] = source_name
                    if cache_key is not None:
                        self._cache.put(
                            cache_key,
                            result.copy()
                            if isinstance(result, pd.DataFrame)
                            else result,
                        )
                        self._populate_individual_caches(
                            func_name, result, args, kwargs
                        )
                    elapsed = time.time() - t_start
                    logger.info(f"{func_name}: {source_name} hit (%.1fs)", elapsed)
                    return result

                _record_source_outcome(func_name, source_name, False)
            elapsed = time.time() - t_start
            logger.info(
                f"{func_name}: all sources exhausted (%.1fs), returning empty", elapsed
            )
            empty = self._empty_result(result_type)
            if cache_key is not None:
                self._cache.put(cache_key, empty)
            return empty
        finally:
            if cache_key is not None:
                self._unregister_inflight(cache_key)

    def _try_sources_field_merge(
        self,
        data_type: str,
        func_name: str,
        *args,
        **kwargs,
    ) -> pd.DataFrame:
        """字段级合并模式：从多个源分别抓取不同字段，拼成完整记录。

        触发条件：
        - kwarg ``merge="field"`` 或 ``merge="strict"``
        - 或 ``self._merge_mode`` 全局开启

        ``merge="strict"`` 等价于 ``cross_validate=True``，会检测同名字段的
        数值差异，超阈值则 log WARNING，但仍然返回 trust order 的值。

        """
        from concurrent.futures import ThreadPoolExecutor, as_completed

        validate = kwargs.pop("cross_validate", False)
        merge_arg = kwargs.pop("merge", None)  # None / "field" / "strict"

        use_merge = merge_arg in ("field", "strict") or self._merge_mode
        if merge_arg == "strict":
            validate = True
        if not use_merge:
            return self._try_sources(data_type, func_name, *args, **kwargs)

        cache_key = make_cache_key(func_name, *args, **kwargs)

        table_name = self._method_to_table.get(func_name) or _METHOD_ALIAS_TABLE.get(
            func_name
        )
        cfg = get_merge_config(table_name) if table_name else None

        # 并发从表级配置允许的商业源抓取。每个源先转成 canonical 表格式，
        # 再交给 FieldMergeEngine；禁止在原始字段名/原始单位上直接 merge。
        if cfg is not None:
            sources = [src for src in cfg.trust_order if src in self._sources]
        else:
            sources = self._get_sources_for_method(func_name, data_type)
        if not sources:
            logger.warning("%s: no configured merge sources are available", func_name)
            return pd.DataFrame()
        results: dict[str, pd.DataFrame] = {}
        with ThreadPoolExecutor(max_workers=min(len(sources), 6)) as ex:
            futures = {
                ex.submit(
                    self._try_single_source, src, func_name, 0, 0, 0, *args, **kwargs
                ): src
                for src in sources
            }
            for future in as_completed(futures):
                src = futures[future]
                try:
                    r = future.result(timeout=_SOURCE_CALL_TIMEOUT)
                    if self._is_valid_result(r):
                        normalized = self._normalize_merge_frame(
                            func_name, src, r, args=args, kwargs=kwargs
                        )
                        if normalized is not None and not normalized.empty:
                            results[src] = normalized
                except Exception as e:
                    logger.debug("merge: %s failed: %s", src, e)

        if not results:
            return pd.DataFrame()

        if len(results) == 1:
            # 只有一个源返回数据，直接用，无需 merge
            single = next(iter(results.values()))
            self._cache.put(cache_key, single)
            return single

        # 获取表主键用于 merge 对齐
        pk = None
        if table_name:
            from qdata.schemas import TABLES

            t = TABLES.get_or_none(table_name)
            if t:
                pk = t.primary_key

        # 合并
        if cfg:
            engine = FieldMergeEngine(cfg)
            merge_result = engine.merge(results, validate=validate, primary_key=pk)
        else:
            merge_result = self._generic_field_merge(results, validate, primary_key=pk)

        # 构建最终 DataFrame
        final_df = merge_result.df.copy()
        if not final_df.empty:
            final_df["_source"] = merge_result.primary_source

            # 恢复 symbol 列（args[0] 可能是单 symbol 字符串或列表）
            if "_merge_symbol" in final_df.columns:
                final_df = final_df.rename(columns={"_merge_symbol": "symbol"})
            elif "symbol" not in final_df.columns and args:
                first_arg = args[0]
                if isinstance(first_arg, str):
                    final_df["symbol"] = first_arg
                elif isinstance(first_arg, list) and len(first_arg) > 0:
                    pass  # 多 symbol 情况在 concat 时已通过 _merge_symbol 处理

        self._cache.put(cache_key, final_df)

        if merge_result.has_conflicts:
            logger.info(
                "%s: field merge complete, %d conflicts detected (validate=%s)",
                func_name,
                len(merge_result.conflict_report),
                validate,
            )

        return final_df

    def _normalize_merge_frame(
        self,
        func_name: str,
        source_name: str,
        result: Any,
        *,
        args: tuple,
        kwargs: dict,
    ) -> pd.DataFrame | None:
        """将 Tushare/AKShare 返回值转成同一张 canonical 表。

        Adapter 可以返回单 symbol 的 DatetimeIndex DataFrame，也可以返回
        ``{symbol: DataFrame}``。合并前必须显式补 symbol、date、adjust 等
        主键，并通过 DataNormalizer 统一列名、类型和单位后的字段契约。
        """
        table_name = self._method_to_table.get(func_name) or _METHOD_ALIAS_TABLE.get(
            func_name
        )
        if table_name not in ("stock_daily", "stock_valuation"):
            return result.copy() if isinstance(result, pd.DataFrame) else None

        frames: list[pd.DataFrame] = []
        if isinstance(result, dict):
            for symbol, frame in result.items():
                if not isinstance(frame, pd.DataFrame) or frame.empty:
                    continue
                frame = frame.copy()
                if "symbol" not in frame.columns:
                    frame["symbol"] = symbol
                frames.append(frame)
        elif isinstance(result, pd.DataFrame):
            if not result.empty:
                frames.append(result.copy())
        if not frames:
            return None

        frame = pd.concat(frames, ignore_index=False)
        if isinstance(frame.index, pd.DatetimeIndex) and frame.index.name is None:
            frame.index.name = "date"
        if "symbol" not in frame.columns and args and isinstance(args[0], str):
            frame["symbol"] = args[0]

        if table_name == "stock_daily" and "adjust" not in frame.columns:
            frame["adjust"] = kwargs.get("adjust", "qfq")

        from ..schemas import get_table_schema
        from ..data_download.normalizers import DataNormalizer

        normalized = DataNormalizer.normalize(table_name, frame)
        if normalized.empty:
            return None
        schema = get_table_schema(table_name)
        if schema is not None:
            # The combined interface is a canonical contract. Provider-only
            # diagnostics such as Tushare's ts_code must not leak downstream.
            keep = [col for col in schema.schema if col in normalized.columns]
            normalized = normalized[keep]
        normalized["_source"] = source_name
        return normalized

    def _generic_field_merge(
        self,
        dataframes: dict[str, pd.DataFrame],
        validate: bool = False,
        primary_key: list[str] | None = None,
    ) -> MergeResult:
        """无显式配置时的通用合并：按数据字典 trust_order 拼接字段。

        逻辑：base = trust_order 第一个返回数据的源；
        其余源补充 base 中不存在的列。
        """
        if not dataframes:
            return MergeResult(df=pd.DataFrame())

        trust_order = ("tushare",) + tuple(
            s for s in dataframes if s != "tushare"
        )
        base_source = ""
        base_df = pd.DataFrame()
        merged = pd.DataFrame()
        source_map: dict[str, str] = {}

        for src in trust_order:
            if src not in dataframes or dataframes[src].empty:
                continue
            df = dataframes[src]
            if base_df.empty:
                base_df = df.copy()
                merged = df.copy()
                base_source = src
                for col in merged.columns:
                    if col not in ("_source",):
                        source_map[col] = src
            else:
                for col in df.columns:
                    if col in ("_source",) or col in merged.columns:
                        continue
                    merged[col] = df[col]
                    source_map[col] = src

        if merged.empty:
            return MergeResult(df=pd.DataFrame())

        # 统计 primary_source
        from collections import Counter

        if source_map:
            counts = Counter(source_map.values())
            base_source = counts.most_common(1)[0][0]

        conflict_report: list[dict] = []
        if validate:
            # 简单冲突检测：数值列在多源间偏差 > 1%
            for col in merged.columns:
                if col in ("_source",) or not pd.api.types.is_numeric_dtype(
                    merged[col]
                ):
                    continue
                src_vals = {}
                for src, df in dataframes.items():
                    if col not in df.columns:
                        continue
                    try:
                        val = float(df[col].dropna().mean())
                        src_vals[src] = val
                    except (ValueError, TypeError):
                        continue
                if len(src_vals) < 2:
                    continue
                avg = sum(src_vals.values()) / len(src_vals)
                if avg == 0:
                    continue
                max_div = max(abs(v - avg) / abs(avg) for v in src_vals.values())
                if max_div > 0.01:
                    conflict_report.append(
                        {
                            "field": col,
                            "values_by_source": src_vals,
                            "divergence_pct": round(max_div * 100, 4),
                        }
                    )
                    logger.warning(
                        "generic_field_merge: conflict field=%s divergence=%.2f%% values=%s",
                        col,
                        max_div * 100,
                        src_vals,
                    )

        return MergeResult(
            df=merged,
            source_map=source_map,
            conflict_report=conflict_report,
            primary_source=base_source,
        )

    def _register_inflight(self, cache_key: str):
        """Register key as in-flight. Returns Event if this thread should fetch, None if another is already fetching."""
        with self._in_flight_lock:
            existing = self._in_flight.get(cache_key)
            if existing is not None:
                _event, _thread_id = existing
                if _thread_id == threading.get_ident():
                    return _event
                return None
            event = threading.Event()
            self._in_flight[cache_key] = (event, threading.get_ident())
            return event

    def _wait_inflight(self, cache_key: str):
        with self._in_flight_lock:
            entry = self._in_flight.get(cache_key)
        if entry is None:
            return
        event, owner_tid = entry
        if owner_tid == threading.get_ident():
            return
        event.wait(timeout=_INFLIGHT_MAX_WAIT)

    def _unregister_inflight(self, cache_key: str):
        with self._in_flight_lock:
            entry = self._in_flight.pop(cache_key, None)
        if entry is not None:
            entry[0].set()

    def _try_single_source(
        self,
        source_name: str,
        func_name: str,
        max_retries: int,
        backoff: float,
        backoff_factor: float,
        *args,
        **kwargs,
    ):
        """Try a single source with retries and backup methods. Returns result or None."""
        source = self._sources.get(source_name)
        if source is None:
            return None
        _timeout = _SOURCE_CALL_TIMEOUT_OVERRIDES.get(func_name, _SOURCE_CALL_TIMEOUT)

        backup_methods = getattr(source, "_BACKUP_METHODS", {}).get(func_name, [])
        all_methods = [func_name] + backup_methods

        for method_name in all_methods:
            method = getattr(source, method_name, None)
            if method is None:
                continue

            for attempt in range(max_retries + 1):
                try:
                    if source_name == "storage":
                        result = method(*args, **kwargs)
                    else:
                        result = self._call_with_timeout(
                            method, args, kwargs, source_name, method_name
                        )

                    if self._is_valid_result(result):
                        self._circuit_breaker.record_success(source_name)
                        return result

                    if attempt == 0 and method_name == func_name:
                        logger.warning(
                            f"{source_name}.{method_name} returned empty result"
                        )

                    if method_name == func_name:
                        break

                except FutureTimeoutError:
                    logger.warning(
                        f"{source_name}.{method_name} timed out (%.1fs), "
                        f"attempt {attempt + 1}/{max_retries}",
                        _timeout,
                    )
                    if method_name == func_name:
                        continue
                    break

                except NotImplementedError:
                    break

                except Exception as e:
                    error_type = classify_error(e)
                    if error_type == ErrorType.RETRYABLE:
                        if attempt < max_retries:
                            delay = backoff * (backoff_factor**attempt)
                            logger.warning(
                                f"{source_name}.{method_name} failed (retryable), "
                                f"attempt {attempt + 1}/{max_retries}, "
                                f"retrying in {delay:.1f}s: {e}"
                            )
                            time.sleep(delay)
                            continue
                        logger.error(
                            f"{source_name}.{method_name} failed after {max_retries} retries: {e}"
                        )
                    elif error_type == ErrorType.API_ERROR:
                        logger.error(
                            f"{source_name}.{method_name} failed (api_error): {e}"
                        )
                    elif error_type == ErrorType.FATAL:
                        logger.error(f"{source_name}.{method_name} failed (fatal): {e}")

                    if method_name == func_name:
                        _record_source_outcome(func_name, source_name, False)
                        self._circuit_breaker.record_failure(source_name)
                        break
        return None

    def _call_with_timeout(self, method, args, kwargs, source_name, method_name):
        """通过共享的、容量上限 32 的 ThreadPoolExecutor 执行调用，带超时。

        concurrent.futures.Future.cancel() 只能取消尚未开始执行的任务——Python
        无法强制终止运行中的线程，超时后仍在跑的底层 HTTP 调用会继续跑完，这点
        与旧实现一样无法根治（更彻底的修法是在 adapter 的 HTTP 调用上直接设置
        超时，见 ADR/工作方案）。但用共享池取代无界的
        threading.Thread(daemon=True)（旧实现每次超时都新起一个永不回收的
        守护线程），把"超时后线程泄漏"的规模从无界收敛到至多 32 个；排队中
        尚未开始执行的调用可以被 cancel() 干净丢弃，不再占用一个线程去跑
        注定被丢弃的结果。
        """
        timeout = _SOURCE_CALL_TIMEOUT_OVERRIDES.get(method_name, _SOURCE_CALL_TIMEOUT)
        future = self._get_call_pool().submit(method, *args, **kwargs)
        try:
            return future.result(timeout=timeout)
        except FutureTimeoutError:
            cancelled = future.cancel()
            logger.warning(
                "%s.%s timed out (%.1fs)%s",
                source_name,
                method_name,
                timeout,
                ""
                if cancelled
                else " and could not be cancelled — already running in pool worker",
            )
            raise FutureTimeoutError(f"{source_name}.{method_name} timed out") from None

    def _populate_individual_caches(
        self, func_name: str, result: Any, args: tuple, kwargs: dict
    ):
        """When a batch call returns dict or DataFrame with symbol column, also cache individual symbol entries."""
        if isinstance(result, dict):
            for sym, df in result.items():
                if df is not None and not (isinstance(df, pd.DataFrame) and df.empty):
                    ind_key = make_cache_key(func_name, sym, *args[1:], **kwargs)
                    self._cache.put(
                        ind_key, df.copy() if isinstance(df, pd.DataFrame) else df
                    )
        elif isinstance(result, pd.DataFrame) and "symbol" in result.columns:
            for sym, group in result.groupby("symbol"):
                ind_key = make_cache_key(func_name, sym, *args[1:], **kwargs)
                self._cache.put(ind_key, group.copy())


def _auto_generate_router_methods():
    for method_name, (cat, extra) in _ROUTER_CATEGORY.items():

        def _make_dispatch(name, category, extra_kwargs):
            orig = getattr(AbstractDataSource, name, None)

            def _dispatch(self, *args, **kwargs):
                merged = {**extra_kwargs, **kwargs}
                if merged.get("merge") in ("field", "strict") or self._merge_mode:
                    if extra_kwargs.get("_result_type", pd.DataFrame) is pd.DataFrame:
                        return self._try_sources_field_merge(
                            category, name, *args, **merged
                        )
                return self._try_sources(category, name, *args, **merged)

            if callable(orig):
                _dispatch = functools.wraps(orig)(_dispatch)
            else:
                _dispatch.__name__ = name
            return _dispatch

        setattr(AutoDataSource, method_name, _make_dispatch(method_name, cat, extra))


_auto_generate_router_methods()


atexit.register(AutoDataSource._shutdown_call_pool)


def init_auto_data_source() -> None:
    DataSourceContext.set_data_source(AutoDataSource())
