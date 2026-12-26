"""Shared builders for v1 kernel tests.

Every helper publishes through the real ingestion path, so a test can never
exercise a shortcut that production does not have.
"""
from __future__ import annotations

from collections.abc import Sequence

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.ingestion import IngestionService
from qdata.providers import FrameProvider, ProviderBinding, ProviderRegistry

TRADING_DAYS = ("2025-01-02", "2025-01-03", "2025-01-06", "2025-01-07")


def binding(
    dataset: str, source_id: str, *, role: str = "authoritative", priority: int = 10
) -> ProviderBinding:
    contract = DEFAULT_CONTRACTS.get(dataset)
    return ProviderBinding(
        source_id=source_id,
        provider_family=source_id.split(".")[0],
        upstream=source_id.split(".")[0],
        endpoint=source_id.split(".")[-1],
        dataset=dataset,
        role=role,
        priority=priority,
        supported_fields=contract.field_names,
    )


def daily_frame(day: str, symbols: Sequence[str] = ("000001", "600000"), close: float = 10.0) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": list(symbols),
            "date": [day] * len(symbols),
            "adjust": ["none"] * len(symbols),
            "open": [close - 0.5] * len(symbols),
            "high": [close + 0.5] * len(symbols),
            "low": [close - 1.0] * len(symbols),
            "close": [close + i for i in range(len(symbols))],
            "volume": [1000.0 * (i + 1) for i in range(len(symbols))],
        }
    )


def calendar_frame(days: Sequence[str] = TRADING_DAYS, fetch_date: str = "2025-01-08") -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": list(days),
            "is_trading_day": [True] * len(days),
            "fetch_date": [fetch_date] * len(days),
        }
    )


def adj_factor_frame(
    day: str, symbols: Sequence[str] = ("000001", "600000"), factor: float = 1.0
) -> pd.DataFrame:
    return pd.DataFrame(
        {"symbol": list(symbols), "date": [day] * len(symbols), "adj_factor": [factor] * len(symbols)}
    )


def service_with(
    root,
    frames: dict[str, dict[str, pd.DataFrame]],
    *,
    roles: dict[str, str] | None = None,
) -> IngestionService:
    """Build an ingestion service whose sources are in-memory fixtures."""
    registry = ProviderRegistry()
    bindings = []
    for source_id, per_partition in frames.items():
        dataset = source_id.split("::")[0]
        real_id = source_id.split("::")[1]
        b = binding(dataset, real_id, role=(roles or {}).get(real_id, "authoritative"),
                    priority=10 if (roles or {}).get(real_id, "authoritative") == "authoritative" else 20)
        bindings.append(b)
        registry.register(real_id, FrameProvider(b, per_partition))
    service = IngestionService(root, providers=registry)
    service.register_contracts()
    service.register_bindings(bindings)
    return service


def publish_daily(
    root,
    days: Sequence[str] = TRADING_DAYS,
    *,
    with_calendar: bool = True,
    source_id: str = "fixture.daily",
):
    """Publish stock_daily (and optionally the calendar) for the given days."""
    # Reference data first: the daily planner uses the calendar to decide which
    # days it is even supposed to fetch.
    if with_calendar:
        cal = service_with(root, {"trading_calendar::fixture.calendar": {"2025-01-08": calendar_frame(days)}})
        cal.run(cal.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    service = service_with(
        root,
        {f"stock_daily::{source_id}": {day: daily_frame(day) for day in days}},
    )
    return service.run(service.plan(["stock_daily"], start=days[0], end=days[-1], mode="full"))
