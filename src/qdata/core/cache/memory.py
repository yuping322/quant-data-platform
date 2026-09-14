"""内存缓存层 - 进程内数据缓存，带 TTL 和容量限制"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


class DataCache:
    """进程内数据缓存，带 TTL 和容量限制

    用于缓存行情、估值等重复读取的数据。
    """

    def __init__(self, max_items: int = 1000, ttl_seconds: int = 3600):
        self.max_items = max_items
        self.ttl_seconds = ttl_seconds
        self._cache: dict[str, tuple[float, Any]] = {}
        self._lock = threading.Lock()
        self._hits = 0
        self._misses = 0

    def get(self, key: str) -> Any | None:
        with self._lock:
            if key not in self._cache:
                self._misses += 1
                return None

            ts, value = self._cache[key]
            if time.time() - ts > self.ttl_seconds:
                del self._cache[key]
                self._misses += 1
                return None

            self._hits += 1
            logger.debug("Cache hit: %s", key[:60])
            return value

    def put(self, key: str, value: Any) -> None:
        with self._lock:
            if self.max_items > 0 and len(self._cache) >= self.max_items:
                self._evict_oldest()
            self._cache[key] = (time.time(), value)

    def invalidate(self, key: str | None = None) -> int:
        with self._lock:
            if key:
                return 1 if self._cache.pop(key, None) is not None else 0
            count = len(self._cache)
            self._cache.clear()
            return count

    def invalidate_prefix(self, prefix: str) -> int:
        """Invalidate all cached keys that start with the given prefix."""
        with self._lock:
            keys_to_del = [k for k in self._cache if k.startswith(prefix)]
            for k in keys_to_del:
                del self._cache[k]
            return len(keys_to_del)

    @property
    def hit_rate(self) -> float:
        total = self._hits + self._misses
        return self._hits / total if total > 0 else 0.0

    @property
    def size(self) -> int:
        return len(self._cache)

    def stats(self) -> dict:
        return {
            "size": self.size,
            "hits": self._hits,
            "misses": self._misses,
            "hit_rate": round(self.hit_rate, 4),
        }

    def _evict_oldest(self) -> None:
        if not self._cache:
            return
        oldest_key = min(self._cache, key=lambda k: self._cache[k][0])
        del self._cache[oldest_key]


def make_cache_key(func_name: str, *args, **kwargs) -> str:
    """生成缓存 key"""
    parts = {"func": func_name}
    for i, v in enumerate(args):
        if isinstance(v, list):
            parts[f"arg_{i}"] = tuple(sorted(v)) if v else ()
        else:
            parts[f"arg_{i}"] = v
    for k, v in sorted(kwargs.items()):
        if isinstance(v, pd.DataFrame):
            continue
        if isinstance(v, list):
            parts[k] = tuple(sorted(v)) if v else ()
        else:
            parts[k] = v
    raw = json.dumps(parts, sort_keys=True, default=str)
    return f"data:{hashlib.md5(raw.encode()).hexdigest()[:16]}"


from qdata.core.config import DATA_CACHE_MAX_ITEMS, DATA_CACHE_TTL_SECONDS

_global_cache = DataCache(
    max_items=DATA_CACHE_MAX_ITEMS, ttl_seconds=DATA_CACHE_TTL_SECONDS
)


def get_data_cache() -> DataCache:
    return _global_cache


import functools


def cached_fetch(func):
    """装饰器：缓存数据获取函数的结果"""

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        key = make_cache_key(func.__name__, *args, **kwargs)
        result = _global_cache.get(key)
        if result is not None:
            return result.copy() if isinstance(result, pd.DataFrame) else result

        result = func(*args, **kwargs)
        if result is not None and not (
            isinstance(result, pd.DataFrame) and result.empty
        ):
            _global_cache.put(
                key, result.copy() if isinstance(result, pd.DataFrame) else result
            )
        return result

    return wrapper
