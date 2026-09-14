"""Shared error handling utilities for data adapters."""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError

logger = logging.getLogger(__name__)

RETRYABLE_EXCEPTIONS = (
    ConnectionError,
    TimeoutError,
    OSError,
)

API_EXCEPTIONS = (
    ArithmeticError,  # ZeroDivisionError, FloatingPointError, OverflowError
    ValueError,
    KeyError,
    TypeError,
    IndexError,
    RuntimeError,
    ConnectionError,
    TimeoutError,
    OSError,
    ImportError,
    AttributeError,
)

# 必须传播的异常（不可被 API_EXCEPTIONS 吞没）
_MUST_RERAISE = (
    KeyboardInterrupt,
    SystemExit,
    MemoryError,
)

# 共享线程池，避免每次调用创建新线程
_EXECUTOR = ThreadPoolExecutor(max_workers=4)


def log_api_error(action: str, e: Exception, level: str = "error") -> None:
    """统一记录 API 调用错误日志"""
    log_fn = getattr(logger, level)
    msg = str(e)
    try:
        if "429" in msg:
            log_fn("%s failed (rate limit): %s", action, e)
        elif "timeout" in msg.lower() or "timed out" in msg.lower():
            log_fn("%s failed (timeout): %s", action, e)
        else:
            log_fn("%s failed (unknown, %s): %s", action, type(e).__name__, e)
    except Exception:
        log_fn("%s failed (unknown, %s): %s", action, type(e).__name__, e)


def call_with_timeout(fn, timeout: float = 30.0, *args, **kwargs):
    """带超时的函数调用，使用共享线程池"""
    future = _EXECUTOR.submit(fn, *args, **kwargs)
    try:
        return future.result(timeout=timeout)
    except FutureTimeoutError:
        logger.warning(
            "%s timed out after %.0fs",
            getattr(fn, "__name__", "unknown"),
            timeout,
        )
        return None


_SUBPROCESS_CALL_SCRIPT = (
    "import pickle, sys\n"
    "import akshare as ak\n"
    "fn = getattr(ak, sys.argv[1])\n"
    "kwargs = pickle.load(open(sys.argv[2], 'rb'))\n"
    "try:\n"
    "    result = fn(**kwargs)\n"
    "except Exception as e:\n"
    "    result = e\n"
    "pickle.dump(result, open(sys.argv[3], 'wb'))\n"
)


def call_akshare_in_subprocess(func_name: str, timeout: float = 20.0, **kwargs):
    """在独立子进程调用 akshare 函数，返回 DataFrame 或 None（超时/崩溃）。

    部分 akshare 接口（如 *_ths 系列）内部用 py_mini_racer（内嵌 V8）解密页面。
    V8 isolate 的创建/销毁必须限定在单一进程生命周期内——通过共享线程池
    （call_with_timeout）调用这类接口，在进程退出阶段清理线程时会与 V8
    的 isolate 销毁产生跨线程冲突，触发 SIGSEGV（"Disposing the isolate
    that is entered by a thread"），且无法被 Python 异常捕获。子进程隔离
    彻底规避此问题：V8 isolate 随子进程一起创建和销毁，互不干扰。
    """
    import os
    import pickle
    import subprocess
    import sys
    import tempfile

    with (
        tempfile.NamedTemporaryFile(suffix=".pkl", delete=False) as kwf,
        tempfile.NamedTemporaryFile(suffix=".pkl", delete=False) as outf,
    ):
        kwargs_path, out_path = kwf.name, outf.name
    try:
        pickle.dump(kwargs, open(kwargs_path, "wb"))
        proc = subprocess.run(
            [sys.executable, "-c", _SUBPROCESS_CALL_SCRIPT, func_name, kwargs_path, out_path],
            timeout=timeout,
            capture_output=True,
        )
        if proc.returncode != 0 or not os.path.exists(out_path):
            logger.warning(
                "%s subprocess call failed (returncode=%s)", func_name, proc.returncode
            )
            return None
        with open(out_path, "rb") as f:
            result = pickle.load(f)
        if isinstance(result, Exception):
            raise result
        return result
    except subprocess.TimeoutExpired:
        logger.warning("%s subprocess call timed out after %.0fs", func_name, timeout)
        return None
    finally:
        for p in (kwargs_path, out_path):
            try:
                os.unlink(p)
            except OSError:
                pass
