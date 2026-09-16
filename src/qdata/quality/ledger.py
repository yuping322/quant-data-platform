"""Persistent quality ledger.

Gate outcomes go into the catalog, not only into a log line, so "was 2026-09-11
ever validated, and what failed" is a query rather than an archaeology exercise.
"""
from __future__ import annotations

from typing import Any

from qdata.catalog import Catalog


class QualityLedger:
    def __init__(self, catalog: Catalog):
        self.catalog = catalog

    def record(
        self,
        *,
        run_id: str,
        dataset: str,
        layer: str,
        status: str,
        metrics: dict[str, Any],
        partition_value: str | None = None,
    ) -> str:
        return self.catalog.record_quality(
            run_id=run_id, dataset=dataset, partition_value=partition_value,
            layer=layer, status=status, metrics=metrics,
        )

    def gate(
        self,
        *,
        dataset: str,
        frame: Any,
        required: tuple[str, ...] = (),
        primary_key: tuple[str, ...] = (),
    ) -> tuple[bool, dict[str, Any]]:
        missing_required: dict[str, int] = {
            c: int(frame[c].isna().sum()) for c in required if c in frame.columns
        }
        duplicate_keys = (
            int(frame.duplicated(list(primary_key)).sum())
            if primary_key and all(c in frame.columns for c in primary_key)
            else 0
        )
        metrics: dict[str, Any] = {
            "rows": len(frame),
            "missing_required": missing_required,
            "duplicate_keys": duplicate_keys,
        }
        ok = not any(missing_required.values()) and duplicate_keys == 0
        return ok, metrics

    def history(self, dataset: str, limit: int = 20) -> list[dict[str, Any]]:
        return self.catalog.dataset_status(dataset)["recent_quality"][:limit]


__all__ = ["QualityLedger"]
