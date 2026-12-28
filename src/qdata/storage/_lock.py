"""Cross-process file lock for catalog coordination.

Unix: uses ``fcntl.flock()``.
Windows: uses ``msvcrt.locking()`` (exclusive lock only).
"""

from __future__ import annotations

import logging
import os
import sys
import time
from pathlib import Path
from typing import IO, Any, Literal

logger = logging.getLogger(__name__)


class LockTimeoutError(TimeoutError):
    """Raised when a cross-process file lock cannot be acquired before timeout."""


class FileLock:
    """Cross-process advisory lock backed by a persistent ``.lock`` file."""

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
                        self._lock_file = open(self.lock_path, "a+")  # noqa: SIM115
                        self._lock_file.seek(0)
                        msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]
                        self._lock_file.seek(0)
                        self._lock_file.truncate(0)
                        self._lock_file.write(str(os.getpid()))
                        self._lock_file.flush()
                        return True
                    except PermissionError:
                        if self._lock_file:
                            self._lock_file.close()
                        self._lock_file = None
                        raise
                    except OSError:
                        if self._lock_file:
                            self._lock_file.close()
                        self._lock_file = None
                else:
                    import fcntl

                    try:
                        self._lock_file = open(self.lock_path, "a+")  # noqa: SIM115
                        fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        self._lock_file.seek(0)
                        self._lock_file.truncate(0)
                        self._lock_file.write(str(os.getpid()))
                        self._lock_file.flush()
                        return True
                    except PermissionError:
                        if self._lock_file:
                            self._lock_file.close()
                        self._lock_file = None
                        raise
                    except OSError:
                        if self._lock_file:
                            self._lock_file.close()
                        self._lock_file = None
            except PermissionError:
                if self._lock_file:
                    self._lock_file.close()
                    self._lock_file = None
                raise
            except OSError:
                if self._lock_file:
                    self._lock_file.close()
                    self._lock_file = None

            if time.time() - start > self.timeout:
                logger.error("Failed to acquire lock: %s (timeout)", self.lock_path)
                return False
            time.sleep(0.1)

    def release(self) -> None:
        if self._lock_file:
            from contextlib import suppress

            if self._is_windows:
                import msvcrt

                with suppress(OSError):
                    msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]
            else:
                import fcntl

                with suppress(OSError):
                    fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
            self._lock_file.close()
            self._lock_file = None
            # Intentionally do NOT unlink the lock file: unlinking creates a new
            # inode on the next acquire and breaks mutual exclusion while another
            # process still holds flock() on the old inode.

    def __enter__(self) -> FileLock:
        if not self.acquire():
            raise LockTimeoutError(
                f"Failed to acquire lock: {self.lock_path} (timeout={self.timeout}s)"
            )
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        self.release()
        return False


__all__ = ["FileLock", "LockTimeoutError"]
