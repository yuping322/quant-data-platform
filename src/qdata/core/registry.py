"""
Thread-safe Registry base class.

Each domain creates its own subclass with a dedicated ``_items`` dict::

    class FactorRegistry(Registry):
        _items: dict[str, FactorBase] = {}

        @classmethod
        def register(cls, name_or_cls, ...):
            ...

Subclasses automatically get ``get``, ``list``, ``has``, ``clear``.
"""

from __future__ import annotations

import threading
from typing import Any, ClassVar


class Registry:
    """线程安全的注册表基类。

    子类只需定义自己的 ``_items`` 即可复用 register/get/list/has/clear。

    每个子类的 ``_items`` 是独立的 class attribute（Python 属性解析隔离），
    不会跨注册表污染。
    """

    _items: ClassVar[dict[str, Any]] = {}
    _lock: ClassVar[threading.Lock] = threading.Lock()

    @classmethod
    def register(cls, name: str, item: Any) -> Any:
        with cls._lock:
            cls._items[name] = item
        return item

    @classmethod
    def get(cls, name: str) -> Any | None:
        with cls._lock:
            return cls._items.get(name)

    @classmethod
    def list(cls) -> list[str]:
        with cls._lock:
            return list(cls._items.keys())

    @classmethod
    def has(cls, name: str) -> bool:
        with cls._lock:
            return name in cls._items

    @classmethod
    def clear(cls) -> None:
        with cls._lock:
            cls._items.clear()

    @classmethod
    def __len__(cls) -> int:
        with cls._lock:
            return len(cls._items)

    @classmethod
    def __contains__(cls, name: str) -> bool:
        return cls.has(name)
