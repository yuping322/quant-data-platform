from __future__ import annotations

from typing import Protocol

from .canonical import ReadResult


class StorageBackend(Protocol):
    """Minimum surface a storage implementation must offer the read path."""

    def read_paths(self, paths: list[str], *, columns: tuple[str, ...] | None = None) -> ReadResult: ...

    def is_complete(self, version_dir: str) -> bool: ...


__all__ = ["StorageBackend"]
