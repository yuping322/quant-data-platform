"""Atomic file I/O and canonical root-path validation helpers."""

from __future__ import annotations

import gzip
import os
import tempfile
from pathlib import Path


def normalize_root_path(root: str | Path | None, *, allow_env: bool = False) -> Path:
    """Validate and resolve a qdata platform root directory path.

    Rejects empty strings, whitespace-only strings, and paths pointing to an
    existing regular file so callers never accidentally fall back to the
    current working directory (``Path("") == Path(".")``).
    """
    raw: str | Path | None = root
    if raw is None:
        if not allow_env:
            raise ValueError("root is required and must not be None")
        env_val = (
            os.environ.get("QDATA_ROOT", "").strip()
            or os.environ.get("QDATA_MARKET_DATA_DIR", "").strip()
        )
        if not env_val:
            raise ValueError("root is required unless QDATA_ROOT or QDATA_MARKET_DATA_DIR is set")
        raw = env_val

    if isinstance(raw, str):
        cleaned = raw.strip()
        if not cleaned:
            raise ValueError("root path must not be empty or whitespace-only")
        candidate = Path(cleaned)
    else:
        if not str(raw).strip():
            raise ValueError("root path must not be empty or whitespace-only")
        candidate = raw

    resolved = candidate.expanduser().resolve()
    if resolved.exists() and not resolved.is_dir():
        raise NotADirectoryError(f"root path exists and is not a directory: {resolved}")
    return resolved


def write_text_atomic(path: str | Path, text: str, *, encoding: str = "utf-8") -> Path:
    """Atomically write UTF-8 text via same-directory temp file + flush + fsync + os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(target.parent),
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(fd, "w", encoding=encoding) as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return target


def write_bytes_atomic(path: str | Path, data: bytes) -> Path:
    """Atomically write raw bytes via same-directory temp file + flush + fsync + os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(target.parent),
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return target


def write_gzip_atomic(path: str | Path, data: bytes) -> Path:
    """Atomically write gzip-compressed bytes via same-directory temp file + flush + fsync + os.replace."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(target.parent),
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(fd, "wb") as raw_fh:
            with gzip.GzipFile(fileobj=raw_fh, mode="wb") as gz_fh:
                gz_fh.write(data)
            raw_fh.flush()
            os.fsync(raw_fh.fileno())
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return target


__all__ = [
    "normalize_root_path",
    "write_bytes_atomic",
    "write_gzip_atomic",
    "write_text_atomic",
]
