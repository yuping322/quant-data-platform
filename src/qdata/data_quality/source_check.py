"""Data source availability check — test each source's is_available().

Usage:
    from qdata.data_quality.source_check import check_availability, to_table
    result = check_availability()
    print(to_table(result))
"""

from __future__ import annotations

import importlib
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from .source_registry import registry as source_registry

logger = logging.getLogger(__name__)

_SKIP_CLASSES = frozenset({"AbstractDataSource"})


def _try_create(name: str) -> tuple[Any, str | None]:
    """Try to import and instantiate a data source by registry name."""
    for module_suffix in ("_adapter", "_data_adapter", "_cli_adapter"):
        module_name = f"qdata.data.{name}{module_suffix}"
        try:
            mod = importlib.import_module(module_name)
        except ImportError:
            continue
        for attr_name in dir(mod):
            if attr_name in _SKIP_CLASSES:
                continue
            if attr_name.endswith(("DataSource", "DataAdapter")):
                cls = getattr(mod, attr_name)
                if isinstance(cls, type) and not attr_name.startswith("_"):
                    try:
                        return cls(), None
                    except TypeError as e:
                        return None, f"instantiation failed: {e}"
    return None, f"no adapter class found for '{name}'"


def _check_one_source(
    name: str, timeout: float
) -> tuple[str, dict]:
    """Check a single data source's availability."""
    t0 = time.monotonic()

    ds_holder: list[Any] = [None]
    err_holder: list[str | None] = [None]
    create_done = threading.Event()

    def _create():
        ds, err = _try_create(name)
        ds_holder[0] = ds
        err_holder[0] = err
        create_done.set()

    ct = threading.Thread(target=_create, daemon=True)
    ct.start()
    ct.join(timeout=timeout)

    if not create_done.is_set():
        return name, {"available": False, "error": f"timeout ({timeout}s)", "elapsed": round(time.monotonic() - t0, 2)}

    if err_holder[0]:
        return name, {"available": False, "error": err_holder[0], "elapsed": round(time.monotonic() - t0, 2)}

    ds = ds_holder[0]

    ok_holder: list[bool] = [False]
    call_done = threading.Event()

    def _call():
        try:
            ok_holder[0] = bool(ds.is_available())
        except Exception:
            ok_holder[0] = False
        call_done.set()

    call_t = threading.Thread(target=_call, daemon=True)
    call_t.start()
    call_t.join(timeout=timeout)

    ok = ok_holder[0]
    err = None
    if not call_done.is_set():
        ok = False
        err = f"is_available() timeout ({timeout}s)"

    total = round(time.monotonic() - t0, 2)
    return name, {"available": ok, "error": err, "elapsed": total}


def check_availability(
    sources: list[str] | None = None,
    per_source_timeout: float = 30.0,
    max_workers: int = 4,
) -> dict[str, dict]:
    """Check each data source's availability by calling is_available().

    Args:
        sources: Source names to check. None = all registered sources.
        per_source_timeout: Per-source timeout in seconds.
        max_workers: Max parallel checks.

    Returns:
        {source_name: {available: bool, error: str | None, elapsed: float}}
    """
    if sources is None:
        sources = sorted(source_registry.SOURCES.keys())

    results: dict[str, dict] = {}

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        fut_map = {pool.submit(_check_one_source, s, per_source_timeout): s for s in sources}
        for fut in as_completed(fut_map):
            name = fut_map[fut]
            try:
                _, result = fut.result()
                results[name] = result
            except Exception as e:
                results[name] = {"available": False, "error": f"executor error: {e}", "elapsed": 0.0}

    for s in sources:
        if s not in results:
            results[s] = {"available": False, "error": "timeout or skipped", "elapsed": 0.0}

    return dict(sorted(results.items()))


def _fmt(available: bool) -> str:
    return "OK" if available else "✗"


def to_table(results: dict[str, dict]) -> str:
    """Render availability results as a text table."""
    lines: list[str] = []
    p = lines.append

    p("Data source availability check")
    p("")
    ok_count = sum(1 for info in results.values() if info["available"])

    p(f"{'Source':<20} {'Available':<12} {'Elapsed':<10} Note")
    p(f"{'------':<20} {'---------':<12} {'-------':<10} ----")
    for name, info in results.items():
        avail = info["available"]
        err = info.get("error") or ""
        p(f"{name:<20} {_fmt(avail):<12} {info.get('elapsed', 0):<8.1f}s  {err}")
    p("")
    total = len(results)
    p(f"Summary: {ok_count}/{total} available")
    return "\n".join(lines)
