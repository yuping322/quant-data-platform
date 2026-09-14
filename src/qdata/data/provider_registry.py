"""Provider 能力发现 — 仅保留 discover_methods 供 CLI 使用"""

from __future__ import annotations

from typing import Any


def discover_methods(provider: Any) -> set[str]:
    """自动发现 provider 实现了哪些 get_* 方法。"""
    methods = set()
    for attr_name in dir(provider):
        if attr_name.startswith("get_") and callable(
            getattr(provider, attr_name, None)
        ):
            methods.add(attr_name)
    return methods
