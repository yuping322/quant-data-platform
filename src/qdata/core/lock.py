"""跨进程文件锁

Unix: 使用 fcntl.flock()
Windows: 使用 msvcrt (仅支持独占锁)
"""

from __future__ import annotations

import logging
import os
import sys
import time
from pathlib import Path
from typing import IO

from .exceptions import CacheError, LockTimeoutError

logger = logging.getLogger(__name__)


class FileLock:
    """跨进程文件锁，基于 .lock 文件"""

    def __init__(
        self,
        lock_path: str | Path,
        timeout: float = 30.0,
        allowed_base: Path | None = None,
    ):
        self.lock_path = Path(lock_path).resolve()
        self.timeout = timeout
        self._lock_file: IO[str] | None = None
        self._is_windows = sys.platform == "win32"
        if allowed_base is not None:
            resolved_base = Path(allowed_base).resolve()
            if resolved_base not in self.lock_path.parents and self.lock_path != resolved_base:
                raise ValueError(
                    f"Lock path {self.lock_path} is outside allowed directory {resolved_base}"
                )

    def acquire(self) -> bool:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        start = time.time()
        while True:
            try:
                if self._is_windows:
                    import msvcrt

                    try:
                        self._lock_file = open(self.lock_path, "w")
                        msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                        self._lock_file.write(str(os.getpid()))
                        self._lock_file.flush()
                        return True
                    except OSError:
                        if self._lock_file:
                            self._lock_file.close()
                        self._lock_file = None
                else:
                    import fcntl

                    try:
                        self._lock_file = open(self.lock_path, "w")
                        fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        self._lock_file.write(str(os.getpid()))
                        self._lock_file.flush()
                        return True
                    except OSError:
                        if self._lock_file:
                            self._lock_file.close()
                        self._lock_file = None
            except OSError:
                if self._lock_file:
                    self._lock_file.close()
                    self._lock_file = None

            if time.time() - start > self.timeout:
                logger.error("Failed to acquire lock: %s (timeout)", self.lock_path)
                return False
            time.sleep(0.1)

    def release(self):
        if self._lock_file:
            if self._is_windows:
                import msvcrt

                try:
                    msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl

                try:
                    fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
            self._lock_file.close()
            self._lock_file = None
            # 不 unlink 锁文件：unlink 后立即被第三个进程重建会产生新 inode，
            # 若还有进程持有旧 inode 上的 fd/flock，两边会同时认为自己持锁，
            # 互斥失效。锁文件常驻，成本是一个空文件；孤儿锁文件由运维/gc 清理。

    def __enter__(self):
        if not self.acquire():
            raise LockTimeoutError(
                f"Failed to acquire lock: {self.lock_path} (timeout={self.timeout}s)"
            )
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()
        return False


__all__ = ["FileLock", "LockTimeoutError"]
