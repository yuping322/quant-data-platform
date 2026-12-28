"""Immutable Parquet canonical store used by qdata v1.

A partition version is content addressed and *published by a single directory
rename*.  Nothing outside :meth:`CanonicalStore.write_version` ever observes a
half written version directory, so a crash can leave temporary state behind but
can never leave a version that is registered-but-empty.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import tempfile
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from ._io import write_text_atomic
from ._parquet import write_atomic_parquet

logger = logging.getLogger(__name__)

# A version directory is only trustworthy when this file is present; it is
# written last inside the staging directory, before the directory is renamed
# into place, so its presence proves every sibling file was flushed.
COMMIT_MARKER = "_COMMITTED"

_REQUIRED_FILES = ("data.parquet", "provenance.json", COMMIT_MARKER)


def _safe(value: str) -> str:
    return str(value).replace("/", "%2F").replace("\\", "%5C")


class IncompleteVersionError(RuntimeError):
    """Raised when a registered version directory is missing its payload."""


@dataclass(frozen=True)
class ReadResult:
    """Outcome of reading a set of partition paths.

    ``missing`` is never silently dropped: the caller turns it into an explicit
    coverage gap so a truncated read cannot be reported as a complete one.
    """

    frame: pd.DataFrame
    missing: tuple[str, ...] = ()


class CanonicalStore:
    def __init__(self, root: str | Path, *, read_only: bool = False):
        self.root = Path(root)
        self.read_only = read_only
        self.canonical = self.root / "canonical"
        self.staging = self.root / "staging"
        if not read_only:
            self.canonical.mkdir(parents=True, exist_ok=True)
            self.staging.mkdir(parents=True, exist_ok=True)

    def to_relative_path(self, path: str | Path) -> str:
        """Convert a path under ``self.root`` to a portable POSIX relative path."""
        candidate = Path(path)
        try:
            return candidate.resolve().relative_to(self.root.resolve()).as_posix()
        except ValueError:
            normalized = str(path).replace("\\", "/")
            marker = "/canonical/"
            if marker in normalized:
                return f"canonical/{normalized.split(marker, 1)[1]}"
            return str(path)

    def resolve_path(self, path: str | Path) -> Path:
        """Resolve a stored relative (or moved absolute) path against ``self.root``."""
        candidate = Path(path)
        if not candidate.is_absolute():
            return self.root / candidate
        if candidate.exists():
            return candidate
        normalized = str(path).replace("\\", "/")
        marker = "/canonical/"
        if marker in normalized:
            return self.root / "canonical" / normalized.split(marker, 1)[1]
        return candidate

    @staticmethod
    def _checksum(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    @staticmethod
    def is_complete(version_dir: str | Path) -> bool:
        """A version directory counts as published only once it is fully written and self-consistent."""
        base = Path(version_dir)
        for name in _REQUIRED_FILES:
            fp = base / name
            try:
                if not fp.is_file() or fp.stat().st_size <= 0:
                    return False
            except OSError:
                return False
        try:
            committed = (base / COMMIT_MARKER).read_text(encoding="utf-8").strip()
            if not committed:
                return False
            if base.name.startswith("version=v_"):
                suffix = base.name[len("version=v_"):]
                if (
                    len(suffix) == 24
                    and all(ch in "0123456789abcdef" for ch in suffix)
                    and suffix != committed[:24]
                ):
                    return False
            prov = json.loads((base / "provenance.json").read_text(encoding="utf-8"))
            if not isinstance(prov, dict):
                return False
            prov_checksum = prov.get("checksum")
            if prov_checksum is not None and str(prov_checksum).strip() != committed:
                return False
        except (OSError, ValueError, TypeError):
            return False
        return True

    def version_dir(self, dataset: str, partition_value: str, version_id: str) -> Path:
        return (
            self.canonical
            / f"dataset={_safe(dataset)}"
            / f"partition={_safe(partition_value)}"
            / f"version={version_id}"
        )

    @staticmethod
    def normalize(data: pd.DataFrame) -> pd.DataFrame:
        """Stable row and column ordering so re-materialization is byte identical."""
        ordered = data.copy()
        ordered = ordered.reindex(sorted(ordered.columns), axis=1)
        if not ordered.empty:
            ordered = ordered.sort_values(
                list(ordered.columns), kind="mergesort", na_position="last"
            )
        return ordered.reset_index(drop=True)

    def write_version(
        self,
        dataset: str,
        partition_value: str,
        data: pd.DataFrame,
        *,
        contract_version: str = "1.0.0",
        raw_hashes: tuple[str, ...] = (),
        binding_version: str = "1.0.0",
        transform_version: str = "1.0.0",
        merge_policy_version: str = "1.0.0",
        provenance: dict[str, Any] | None = None,
        field_state: pd.DataFrame | None = None,
    ) -> dict[str, str]:
        if self.read_only:
            raise PermissionError("CanonicalStore is read-only")
        payload = "|".join(
            [*sorted(raw_hashes), contract_version, binding_version, transform_version, merge_policy_version]
        )
        materialization_id = hashlib.sha256(payload.encode()).hexdigest()

        self.staging.mkdir(parents=True, exist_ok=True)
        temp = Path(tempfile.mkdtemp(prefix="version-", dir=self.staging))
        try:
            data_path = temp / "data.parquet"
            write_atomic_parquet(self.normalize(data), data_path, compression="zstd")
            checksum = self._checksum(data_path)
            version_id = f"v_{checksum[:24]}"
            final = self.version_dir(dataset, partition_value, version_id)

            if self.is_complete(final):
                # Identical content is already published; the retry is a no-op.
                return {
                    "version_id": version_id,
                    "path": str(final),
                    "rel_path": self.to_relative_path(final),
                    "data_path": str(final / "data.parquet"),
                    "checksum": checksum,
                    "materialization_id": materialization_id,
                }

            if field_state is not None:
                write_atomic_parquet(field_state, temp / "field_state.parquet", compression="zstd")
            write_text_atomic(
                temp / "provenance.json",
                json.dumps(
                    {
                        "dataset": dataset,
                        "partition_value": partition_value,
                        "version_id": version_id,
                        "checksum": checksum,
                        "materialization_id": materialization_id,
                        "contract_version": contract_version,
                        "binding_version": binding_version,
                        "transform_version": transform_version,
                        "merge_policy_version": merge_policy_version,
                        "raw_hashes": sorted(raw_hashes),
                        **(provenance or {}),
                    },
                    default=str,
                    sort_keys=True,
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            )
            # Written last: everything above is on disk by the time it appears.
            write_text_atomic(temp / COMMIT_MARKER, checksum)

            final.parent.mkdir(parents=True, exist_ok=True)
            if self.is_complete(final):
                return {
                    "version_id": version_id,
                    "path": str(final),
                    "rel_path": self.to_relative_path(final),
                    "data_path": str(final / "data.parquet"),
                    "checksum": checksum,
                    "materialization_id": materialization_id,
                }
            try:
                os.replace(temp, final)
            except OSError:
                # Either a racing writer committed `final` first, or a previous
                # crash left an incomplete directory at `final`, or cross-device.
                if self.is_complete(final):
                    return {
                        "version_id": version_id,
                        "path": str(final),
                        "rel_path": self.to_relative_path(final),
                        "data_path": str(final / "data.parquet"),
                        "checksum": checksum,
                        "materialization_id": materialization_id,
                    }
                # Atomically move aside an incomplete crashed directory without
                # ever deleting a directory that raced to completion.
                stale_dir = final.parent / f".stale-{version_id}-{uuid.uuid4().hex[:8]}"
                moved_stale = False
                if final.exists() and not self.is_complete(final):
                    try:
                        os.replace(final, stale_dir)
                        moved_stale = True
                    except OSError:
                        if self.is_complete(final):
                            return {
                                "version_id": version_id,
                                "path": str(final),
                                "rel_path": self.to_relative_path(final),
                                "data_path": str(final / "data.parquet"),
                                "checksum": checksum,
                                "materialization_id": materialization_id,
                            }
                try:
                    os.replace(temp, final)
                except OSError:
                    if self.is_complete(final):
                        return {
                            "version_id": version_id,
                            "path": str(final),
                            "rel_path": self.to_relative_path(final),
                            "data_path": str(final / "data.parquet"),
                            "checksum": checksum,
                            "materialization_id": materialization_id,
                        }
                    shutil.copytree(
                        temp,
                        final,
                        dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns(COMMIT_MARKER),
                    )
                    write_text_atomic(final / COMMIT_MARKER, checksum)
                finally:
                    if moved_stale and stale_dir.exists():
                        shutil.rmtree(stale_dir, ignore_errors=True)
            temp = None  # type: ignore[assignment]
        finally:
            if temp is not None and Path(temp).exists():
                shutil.rmtree(temp, ignore_errors=True)

        return {
            "version_id": version_id,
            "path": str(final),
            "rel_path": self.to_relative_path(final),
            "data_path": str(final / "data.parquet"),
            "checksum": checksum,
            "materialization_id": materialization_id,
        }

    def read_paths(
        self, paths: Iterable[str], *, columns: tuple[str, ...] | None = None
    ) -> ReadResult:
        """Read published partitions, reporting any that are absent or incomplete.

        ``columns`` is pushed down to Parquet; unknown names are dropped per file
        rather than raising, because partitions written under an older contract
        version legitimately lack newer fields.
        """
        frames: list[pd.DataFrame] = []
        missing: list[str] = []
        for path in paths:
            version_dir = self.resolve_path(path)
            data_file = version_dir / "data.parquet" if version_dir.is_dir() else version_dir
            if not data_file.exists() or (version_dir.is_dir() and not self.is_complete(version_dir)):
                logger.warning(
                    "Skipping unreadable canonical partition %s: incomplete commit", version_dir
                )
                missing.append(str(version_dir))
                continue
            try:
                if columns:
                    import pyarrow.parquet as pq

                    pf = pq.ParquetFile(data_file)
                    available = set(pf.schema_arrow.names)
                    wanted = [c for c in columns if c in available]
                    if wanted:
                        frames.append(pd.read_parquet(data_file, columns=wanted))
                    else:
                        frames.append(pd.DataFrame(index=range(pf.metadata.num_rows)))
                else:
                    frames.append(pd.read_parquet(data_file))
            except Exception as exc:  # corrupt payload is a gap, not a crash
                logger.warning("Skipping unreadable canonical partition %s: %s", version_dir, exc)
                missing.append(f"{version_dir}: {exc}")
        frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        return ReadResult(frame=frame, missing=tuple(missing))

    def verify(self, version_dir: str | Path) -> None:
        """Raise when a directory the catalog points at is not a valid committed version."""
        resolved = self.resolve_path(version_dir)
        if not self.is_complete(resolved):
            raise IncompleteVersionError(f"{resolved} is not a committed version directory")
        committed = (resolved / COMMIT_MARKER).read_text(encoding="utf-8").strip()
        actual = self._checksum(resolved / "data.parquet")
        if actual != committed:
            raise IncompleteVersionError(
                f"{resolved} checksum mismatch: data.parquet={actual} != _COMMITTED={committed}"
            )

    def gc_staging(self) -> list[str]:
        """Remove staging directories left behind by crashed writers."""
        if self.read_only or not self.staging.exists():
            return []
        removed = []
        for path in self.staging.glob("version-*"):
            if path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
                removed.append(str(path))
        return removed

    def new_request_id(self) -> str:
        return uuid.uuid4().hex


__all__ = ["COMMIT_MARKER", "CanonicalStore", "IncompleteVersionError", "ReadResult"]
