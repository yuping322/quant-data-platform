"""R1 修复验证：共享有界 ThreadPoolExecutor 取代无界 daemon threading.Thread。

见 docs/plans/data_layer_workplan_20260729.md Phase 2.2。旧实现
`_call_with_timeout` 每次超时都新起一个 `threading.Thread(daemon=True)`，
永不回收；新实现改用共享池（`AutoDataSource._get_call_pool()`，
`max_workers=32`），超时后线程数不会随调用次数无界增长。
"""

from __future__ import annotations

import time
from concurrent.futures import TimeoutError as FutureTimeoutError

import pytest

from qdata.data.router import AutoDataSource, get_default_timeout, set_default_timeout


@pytest.fixture
def short_timeout():
    """把默认超时调到 set_default_timeout 允许的最小值（1.0s，内部有
    max(1.0, seconds) 下限），测试完还原，避免污染其它测试的全局状态。"""
    original = get_default_timeout()
    set_default_timeout(1.0)
    yield 1.0
    set_default_timeout(original)


def test_call_pool_is_shared_singleton():
    """_get_call_pool() 每次返回同一个池实例，而不是每次调用新建线程。"""
    pool1 = AutoDataSource._get_call_pool()
    pool2 = AutoDataSource._get_call_pool()
    assert pool1 is pool2
    assert pool1._max_workers == 32


def test_call_with_timeout_raises_promptly(short_timeout):
    """超时应该在 timeout 附近返回，不用等被调用方跑完（此处跑 3s）。"""
    ds = AutoDataSource()

    def _slow(*args, **kwargs):
        time.sleep(3.0)
        return "done"

    start = time.monotonic()
    with pytest.raises(FutureTimeoutError):
        ds._call_with_timeout(_slow, (), {}, "mock_source", "mock_method_prompt")
    elapsed = time.monotonic() - start

    assert elapsed < 2.0, f"应在 ~{short_timeout}s 内返回，实际等了 {elapsed:.2f}s"


def test_repeated_timeouts_do_not_grow_thread_count_unbounded(short_timeout):
    """连续多次超时调用后，共享池的线程数仍然有界（≤ max_workers），
    不会像旧实现那样每次超时都新起一个不回收的线程。"""
    ds = AutoDataSource()
    pool = AutoDataSource._get_call_pool()

    def _slow(*args, **kwargs):
        time.sleep(2.0)
        return "done"

    for i in range(8):
        with pytest.raises(FutureTimeoutError):
            ds._call_with_timeout(
                _slow, (), {}, "mock_source", f"mock_method_bound_{i}"
            )

    assert len(pool._threads) <= pool._max_workers
