"""Shared helper: extend the current snapshot instead of replacing it.

Each ingest pipeline only materializes the datasets/partitions it owns
(``daily_ingest``: stock_daily/daily_basic/adj_factor/trading_calendar;
``fundamental_ingest``: financial_income/financial_balance/financial_cashflow).
``Catalog.create_snapshot`` takes a full partition list with no notion of
"the rest stays as it was" — committing a pipeline's own partitions alone
would silently drop every dataset the *other* pipeline already ingested from
the new "latest" snapshot. This merges the current snapshot's partitions with
the newly materialized ones (new wins per ``(dataset, partition_value)``) so
running either pipeline only ever adds to (or refreshes) "latest", never
truncates it.
"""

from __future__ import annotations

from typing import Any

from qdata.catalog import Catalog


def merge_with_current_snapshot(
    catalog: Catalog, new_partitions: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    current_id = catalog.current_snapshot()
    existing = catalog.snapshot_partitions(current_id) if current_id else []
    merged = {(p["dataset"], str(p["partition_value"])): p for p in existing}
    for p in new_partitions:
        merged[(p["dataset"], str(p["partition_value"]))] = p
    return list(merged.values())


__all__ = ["merge_with_current_snapshot"]
