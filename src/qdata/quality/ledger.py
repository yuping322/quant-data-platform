from __future__ import annotations

from typing import Any

from qdata.catalog import Catalog


class QualityLedger:
    def __init__(self, catalog: Catalog): self.catalog = catalog

    def record(self, *, run_id: str, dataset: str, layer: str, status: str, metrics: dict[str, Any], partition_value: str | None = None) -> str:
        return self.catalog.record_quality(run_id=run_id, dataset=dataset, partition_value=partition_value, layer=layer, status=status, metrics=metrics)

    def gate(self, *, dataset: str, frame, required: tuple[str, ...] = (), primary_key: tuple[str, ...] = ()) -> tuple[bool, dict[str, Any]]:
        metrics = {"rows": len(frame), "missing_required": {c: int(frame[c].isna().sum()) for c in required if c in frame.columns}, "duplicate_keys": int(frame.duplicated(list(primary_key)).sum()) if primary_key and all(c in frame.columns for c in primary_key) else 0}
        ok = not any(metrics["missing_required"].values()) and metrics["duplicate_keys"] == 0
        return ok, metrics


__all__ = ["QualityLedger"]
