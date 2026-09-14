"""Immutable Parquet canonical store used by qdata v1."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import uuid
from pathlib import Path
from typing import Any

import pandas as pd


def _safe(value: str) -> str:
    return str(value).replace("/", "%2F").replace("\\", "%5C")


class CanonicalStore:
    def __init__(self, root: str | Path, *, read_only: bool = False):
        self.root = Path(root)
        self.read_only = read_only
        self.canonical = self.root / "canonical"
        self.staging = self.root / "staging"
        if not read_only:
            self.canonical.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _checksum(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def write_version(self, dataset: str, partition_value: str, data: pd.DataFrame, *, contract_version: str = "1.0.0", raw_hashes: tuple[str, ...] = (), binding_version: str = "1.0.0", transform_version: str = "1.0.0", merge_policy_version: str = "1.0.0", provenance: dict[str, Any] | None = None, field_state: pd.DataFrame | None = None) -> dict[str, str]:
        if self.read_only:
            raise PermissionError("CanonicalStore is read-only")
        payload = "|".join([*sorted(raw_hashes), contract_version, binding_version, transform_version, merge_policy_version])
        materialization_id = hashlib.sha256(payload.encode()).hexdigest()
        with tempfile.TemporaryDirectory(dir=self.staging if self.staging.exists() else None) as temp:
            tmp = Path(temp)
            data_path = tmp / "data.parquet"
            # Stable row/column ordering makes repeated materialization deterministic.
            ordered = data.copy()
            ordered = ordered.reindex(sorted(ordered.columns), axis=1)
            if not ordered.empty:
                ordered = ordered.sort_values(list(ordered.columns), kind="mergesort", na_position="last")
            ordered.to_parquet(data_path, index=False, compression="zstd")
            checksum = self._checksum(data_path)
            version_id = f"v_{checksum[:24]}"
            final = self.canonical / f"dataset={_safe(dataset)}" / f"partition={_safe(partition_value)}" / f"version={version_id}"
            final.parent.mkdir(parents=True, exist_ok=True)
            if not final.exists():
                final.mkdir()
                os.replace(data_path, final / "data.parquet")
                if field_state is not None:
                    field_state.to_parquet(final / "field_state.parquet", index=False, compression="zstd")
                (final / "provenance.json").write_text(json.dumps({"dataset": dataset, "partition_value": partition_value, "version_id": version_id, "checksum": checksum, "materialization_id": materialization_id, "contract_version": contract_version, **(provenance or {})}, default=str, sort_keys=True), encoding="utf-8")
        return {"version_id": version_id, "path": str(final), "data_path": str(final / "data.parquet"), "checksum": checksum, "materialization_id": materialization_id}

    def read_paths(self, paths: list[str]) -> pd.DataFrame:
        frames = [pd.read_parquet(path) for path in paths if Path(path).exists()]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


__all__ = ["CanonicalStore"]
