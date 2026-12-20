"""Unified data source availability probing (migrated from analysis_v2)."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclass
class SourceStatus:
    available: bool
    error: str | None
    elapsed: float
    fetch_pass: bool | None = None


def _check_one_is_available(name: str, timeout: float) -> tuple[str, SourceStatus]:
    from .sources import create_source

    t0 = time.monotonic()
    ds_holder: list[Any] = [None]
    err_holder: list[str | None] = [None]
    done = threading.Event()

    def _create() -> None:
        try:
            ds_holder[0] = create_source(name)
        except Exception as exc:
            err_holder[0] = str(exc)
        done.set()

    t = threading.Thread(target=_create, daemon=True)
    t.start()
    t.join(timeout=timeout)
    if not done.is_set():
        return name, SourceStatus(False, f"timeout ({timeout}s)", round(time.monotonic() - t0, 2))
    if err_holder[0]:
        return name, SourceStatus(False, err_holder[0], round(time.monotonic() - t0, 2))

    ds = ds_holder[0]
    ok_holder: list[bool] = [False]
    call_err: list[str | None] = [None]
    call_done = threading.Event()

    def _call() -> None:
        try:
            ok_holder[0] = bool(ds.is_available())
        except Exception as exc:
            ok_holder[0] = False
            call_err[0] = f"is_available() error: {exc}"
        call_done.set()

    ct = threading.Thread(target=_call, daemon=True)
    ct.start()
    ct.join(timeout=timeout)
    if not call_done.is_set():
        return name, SourceStatus(
            False, f"is_available() timeout ({timeout}s)", round(time.monotonic() - t0, 2)
        )
    return name, SourceStatus(ok_holder[0], call_err[0], round(time.monotonic() - t0, 2))


def _check_one_fetch_test(name: str, timeout: float) -> tuple[str, SourceStatus]:
    from .comparator import ALL_CONFIGS
    from .sources import fetch_from_sources

    t0 = time.monotonic()
    config = ALL_CONFIGS["stock_daily"]()
    now_utc = datetime.now(timezone.utc)
    end = now_utc.strftime("%Y-%m-%d")
    start = (now_utc - timedelta(days=14)).strftime("%Y-%m-%d")
    per_timeout = max(1, int(timeout))
    try:
        results = fetch_from_sources(
            [name], config.method, "000001.SZ",
            start_date=start, end_date=end, count=1,
            per_source_timeout=per_timeout, timeout=per_timeout + 5,
        )
        elapsed = round(time.monotonic() - t0, 3)
        fr = results.get(name)
        if fr is not None and fr.data is not None and not fr.data.empty:
            return name, SourceStatus(True, None, elapsed, fetch_pass=True)
        return name, SourceStatus(False, fr.error if fr else "no result", elapsed, fetch_pass=False)
    except Exception as exc:
        return name, SourceStatus(False, str(exc), round(time.monotonic() - t0, 3), fetch_pass=False)


def check_sources(
    sources: list[str] | None = None,
    *,
    per_source_timeout: float = 30.0,
    max_workers: int = 4,
    timeout: float | None = None,
    fetch_test: bool = False,
) -> dict[str, SourceStatus]:
    from .sources import available_sources

    resolved = sources if sources is not None else available_sources()
    if not resolved:
        return {}
    check_fn: Callable[[str, float], tuple[str, SourceStatus]] = (
        _check_one_fetch_test if fetch_test else _check_one_is_available
    )
    results: dict[str, SourceStatus] = {}
    pool = ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(resolved))))
    timed_out = False
    try:
        fut_map = {pool.submit(check_fn, s, per_source_timeout): s for s in resolved}
        try:
            it = as_completed(fut_map, timeout=timeout) if timeout is not None else as_completed(fut_map)
            for fut in it:
                name = fut_map[fut]
                try:
                    _, status = fut.result()
                    results[name] = status
                except Exception as exc:
                    results[name] = SourceStatus(
                        False, f"executor error: {exc}", 0.0, False if fetch_test else None
                    )
        except TimeoutError:
            timed_out = True
            for fut in fut_map:
                if not fut.done():
                    fut.cancel()
    finally:
        pool.shutdown(wait=not timed_out, cancel_futures=timed_out)
    for s in resolved:
        results.setdefault(s, SourceStatus(False, "timeout or skipped", 0.0, False if fetch_test else None))
    return dict(sorted(results.items()))
