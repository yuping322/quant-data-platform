"""Source registry and parallel data fetcher."""

from __future__ import annotations

import importlib
import logging
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, TimeoutError, as_completed
from pathlib import Path
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


# 自动扫描 data 目录下的所有 *_adapter.py 文件
def _discover_adapters() -> list[tuple[str, str]]:
    """自动发现所有数据源适配器。

    Returns:
        List of (source_name, class_name) tuples
    """
    discovered: list[tuple[str, str]] = []

    # 尝试从 qdata.data 包导入
    try:
        import qdata.data

        data_path = Path(qdata.data.__file__).parent
    except (ImportError, TypeError):
        # 回退到当前文件位置
        data_path = Path(__file__).parent.parent.parent / "data"

    if not data_path.exists():
        logger.debug("data directory not found at %s", data_path)
        return discovered

    for item in data_path.iterdir():
        if not item.is_file() or not item.name.endswith("_adapter.py"):
            continue

        module_name = item.stem  # e.g., "akshare_adapter"
        source_name = module_name.replace("_adapter", "").replace(
            "_data", ""
        )  # e.g., "akshare"

        # 跳过 mock 和非数据源适配器
        if source_name == "mock" or source_name == "data":
            continue

        # 直接从模块中扫描所有 *DataSource/*DataAdapter 类
        try:
            module = importlib.import_module(f"qdata.data.{module_name}")
            for attr_name in dir(module):
                if attr_name.endswith("DataSource") or attr_name.endswith(
                    "DataAdapter"
                ):
                    cls = getattr(module, attr_name)
                    if isinstance(cls, type) and not attr_name.startswith("_"):
                        # 跳过 AbstractDataSource
                        if attr_name == "AbstractDataSource":
                            continue
                        # 从类名推导 source_name
                        # 例如: AKShareDataSource -> akshare
                        #      JoinQuantDataSource -> joinquant
                        _source = attr_name.lower()
                        # 移除后缀
                        for suffix in ["datasource", "dataadapter"]:
                            if _source.endswith(suffix):
                                _source = _source[: -len(suffix)]
                                break
                        # 移除可能的 "_cli" 后缀
                        _source = _source.replace("_cli", "")
                        discovered.append((_source, attr_name, module_name))
                        break  # 每个模块只取第一个 DataSource 类
        except Exception as exc:
            logger.debug("Failed to inspect adapter module %s: %s", module_name, exc)

    return discovered


def _list_available_adapters() -> dict[str, Callable[[], Any]]:
    """动态发现并注册所有数据源适配器."""
    registry: dict[str, Callable[[], Any]] = {}

    for item in _discover_adapters():
        source_name, class_name = item[0], item[1]
        mod_name = item[2] if len(item) > 2 else f"{source_name}_adapter"
        try:
            module = importlib.import_module(f"qdata.data.{mod_name}")
            cls = getattr(module, class_name)
            registry[source_name] = lambda c=cls: c()
            logger.debug("Registered data source: %s", source_name)
        except Exception as e:
            logger.debug("%s not available: %s", source_name, e)

    return registry


_ADAPTER_CACHE: dict[str, Callable[[], Any]] | None = None


def available_sources() -> list[str]:
    global _ADAPTER_CACHE
    if _ADAPTER_CACHE is None:
        _ADAPTER_CACHE = _list_available_adapters()
    return sorted(_ADAPTER_CACHE.keys())


def get_token_env_var(source_name: str) -> str | None:
    """获取数据源的 token 环境变量名。

    约定俗成: ANALYSIS_<SOURCENAME_UPPER>_TOKEN
    """
    env_var = f"ANALYSIS_{source_name.upper()}_TOKEN"
    return env_var


def sources_requiring_token() -> set[str]:
    """返回需要 token 的数据源集合（约定俗成的命名规范）。

    这些数据源只有在配置了对应环境变量时才可用。
    """
    # 约定: 需要 token 的数据源，其环境变量名为 ANALYSIS_<NAME>_TOKEN
    _KNOWN_TOKEN_SOURCES = {
        "tushare",
        "lixinger",
        "tickflow",
        "joinquant",
        "bigquant",
    }
    # 返回那些需要 token 但尚未配置的数据源
    missing_token = set()
    for src in available_sources():
        if src in _KNOWN_TOKEN_SOURCES:
            env_var = get_token_env_var(src)
            if not os.environ.get(env_var):
                missing_token.add(src)
    return missing_token


def create_source(name: str):
    global _ADAPTER_CACHE
    if _ADAPTER_CACHE is None:
        _ADAPTER_CACHE = _list_available_adapters()
    constructor = _ADAPTER_CACHE.get(name)
    if constructor is None:
        raise ValueError(
            f"Unknown source '{name}'. Available: {', '.join(available_sources())}"
        )
    return constructor()


class FetchResult:
    """Result from a single source fetch attempt."""

    __slots__ = ("data", "elapsed", "error", "source")

    def __init__(
        self,
        source: str,
        data: pd.DataFrame | None,
        error: str | None = None,
        elapsed: float = 0.0,
    ):
        self.source = source
        self.data = data
        self.error = error
        self.elapsed = elapsed


def fetch_from_sources(
    sources: list[str],
    method: str,
    *args,
    timeout: int = 60,
    per_source_timeout: int = 25,
    **kwargs,
) -> dict[str, FetchResult]:
    """Fetch data from multiple sources in parallel."""
    results: dict[str, FetchResult] = {}

    def _fetch_one(src_name: str) -> tuple[str, FetchResult]:
        t0 = time.monotonic()
        try:

            def _init_and_call():
                try:
                    ds = create_source(src_name)
                    if not ds.is_available():
                        return None, f"Source '{src_name}' reports unavailable"
                    fn = getattr(ds, method, None)
                    if fn is None:
                        return None, f"Method '{method}' not implemented"
                    return fn(*args, **kwargs), None
                except NotImplementedError:
                    return None, "Not implemented"
                except ValueError as e:
                    err_str = str(e)
                    if (
                        "truth value" in err_str.lower()
                        or "ambiguous" in err_str.lower()
                    ):
                        return None, f"DataFrameTruthError: {e}"
                    return None, f"{type(e).__name__}: {e}"
                except Exception as e:
                    return None, f"{type(e).__name__}: {e}"

            # 使用 daemon thread + join(timeout) 避免嵌套线程池的孤儿线程问题。
            # 注意：daemon thread 只保证主线程不卡死，不释放底层网络资源。
            # 真正的保护依赖各适配器的 HTTP 级超时配置。
            result_holder: dict = {}

            def _wrapper():
                result_holder["result"] = _init_and_call()

            t = threading.Thread(target=_wrapper, daemon=True)
            t.start()
            t.join(timeout=per_source_timeout)

            if t.is_alive():
                # 线程仍在运行（底层网络调用未响应），daemon 属性确保不阻止进程退出
                elapsed = time.monotonic() - t0
                return src_name, FetchResult(
                    src_name, None, f"Timeout ({per_source_timeout}s)", elapsed
                )

            elapsed = time.monotonic() - t0
            data, err_msg = result_holder.get("result", (None, "Unknown error"))
            if err_msg:
                return src_name, FetchResult(src_name, None, err_msg, elapsed)
            if data is None or (isinstance(data, pd.DataFrame) and data.empty):
                return src_name, FetchResult(
                    src_name,
                    data if data is not None else pd.DataFrame(),
                    "Empty result",
                    elapsed,
                )
            return src_name, FetchResult(src_name, data, elapsed=elapsed)
        except Exception as e:
            elapsed = time.monotonic() - t0
            return src_name, FetchResult(
                src_name, None, f"Internal: {type(e).__name__}: {e}", elapsed
            )

    if not sources:
        return results

    max_workers = max(1, min(len(sources), 4))
    pool = ThreadPoolExecutor(max_workers=max_workers)
    timed_out = False
    try:
        fut_map = {pool.submit(_fetch_one, s): s for s in sources}
        try:
            for fut in as_completed(fut_map, timeout=timeout):
                src_name = fut_map[fut]
                try:
                    _, result = fut.result()
                    results[src_name] = result
                except Exception as e:
                    results[src_name] = FetchResult(
                        src_name, None, f"Executor error: {e}"
                    )
        except TimeoutError:
            timed_out = True
            for fut in fut_map:
                if not fut.done():
                    fut.cancel()
    finally:
        pool.shutdown(wait=not timed_out, cancel_futures=timed_out)

    for s in sources:
        if s not in results:
            results[s] = FetchResult(s, None, "No result (timeout or skipped)")

    return results
