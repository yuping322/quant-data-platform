"""In-memory DataFrame provider for deterministic tests and fixture ingestion."""

from __future__ import annotations

import pandas as pd

from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse


class FrameProvider(Provider):
    """A provider backed by an in-memory DataFrame or partition-keyed mapping.

    Uses the exact same ingestion pipeline as production providers so tests never
    exercise a shortcut that bypasses quality gates.
    """

    def __init__(self, binding: ProviderBinding, frames: dict[str, pd.DataFrame] | pd.DataFrame):
        self.binding = binding
        self._frames = frames

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        if isinstance(self._frames, pd.DataFrame):
            return ProviderResponse(data=self._frames.copy())
        key = str(request.parameters.get("partition_value") or request.start or "all")
        frame = self._frames.get(key)
        if frame is None:
            return ProviderResponse(data=pd.DataFrame())
        return ProviderResponse(data=frame.copy())

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (self.binding,)


__all__ = ["FrameProvider"]
