"""Adapter 自动发现：按命名约定扫描 `*_adapter.py`，注册 SOURCE_SPEC 和懒加载工厂。

设计文档：docs/design/mixin_schema_unification_plan_20260730.md「8. Adapter
自动发现与懒加载」。

只发现声明了模块级 `SOURCE_SPEC` + `create_source()` 的 adapter 模块（当前是
akshare/eastmoney/baostock/tushare/efinance/joinquant/lixinger/mootdx/newsnow/
tickflow 十个，即 router.py `_init_sources()` 实际会用到的全部数据源）。没有
这两个模块级名字的 adapter（bigquant/jk2bt/joinquant_cli/mock/ricequant/
thsquant 等）保持不参与自动发现，继续用旧的直接 import 方式接入，不在这里
强行注册可能不成立的能力声明。
"""

from __future__ import annotations

import importlib
import logging
import pkgutil

from ._registry import AutoRegistry

logger = logging.getLogger(__name__)

_DISCOVERED = False
# adapter module -> why it could not be imported.  A missing optional SDK is a
# legitimate state, but it must be visible: a silently shorter source list looks
# exactly like a healthy one.
_UNAVAILABLE: dict[str, str] = {}


def discover_adapters(package: str = "qdata.data") -> None:
    """扫描 `<package>` 下所有 `*_adapter` 模块，注册其 SOURCE_SPEC。

    模块顶层必须能轻量导入（不初始化网络客户端、不读 token、不加载会导致
    平台崩溃的重型可选依赖）；做不到这一点的 adapter 不应该被这个函数发现，
    应继续留在旧的手写 import 分支里。
    """
    global _DISCOVERED
    if _DISCOVERED:
        return
    _DISCOVERED = True
    _UNAVAILABLE.clear()

    pkg = importlib.import_module(package)
    registry = AutoRegistry.get()
    for module_info in pkgutil.iter_modules(pkg.__path__):
        name = module_info.name
        if not name.endswith("_adapter"):
            continue
        try:
            module = importlib.import_module(f"{package}.{name}")
        except ImportError as e:
            source = name[: -len("_adapter")]
            _UNAVAILABLE[source] = str(e)
            logger.info(
                "adapter_discovery: %s 不可用（缺少可选依赖）: %s", source, e
            )
            continue

        spec = getattr(module, "SOURCE_SPEC", None)
        factory = getattr(module, "create_source", None)
        if spec is None or factory is None:
            continue  # 未声明发现契约的 adapter，保持旧路径接入

        registry.register_source(spec, factory)


def unavailable_adapters() -> dict[str, str]:
    """Adapters that declare the discovery contract but could not be imported.

    Callers use this to tell "this source does not exist" apart from "this source
    exists but its SDK is not installed here".
    """
    discover_adapters()
    return dict(_UNAVAILABLE)


def routed_sources() -> set[str]:
    """Every source the router can route to in a fully provisioned environment."""
    from ._registry import AutoRegistry

    discover_adapters()
    return set(AutoRegistry.get().build().source_specs) | set(_UNAVAILABLE)


__all__ = ["discover_adapters", "routed_sources", "unavailable_adapters"]
