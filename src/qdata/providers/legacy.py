"""Bridge from the v1 provider SPI to the migrated router.

This exists so the write path can be switched over before every endpoint has a
hand-written plugin.  The legacy router is imported lazily *inside* ``fetch`` --
importing it at module scope would drag provider SDKs into the read path and
break the guarantee that a query never touches the network.
"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pandas as pd

from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse


class LegacyRouterProvider(Provider):
    """Calls one legacy ``qdata.data`` API method for one dataset."""

    def __init__(self, binding: ProviderBinding, caller: Callable[..., Any] | None = None):
        self.binding = binding
        self._caller = caller

    def _resolve(self) -> Callable[..., Any]:
        if self._caller is not None:
            return self._caller
        import qdata.data as legacy  # imported here on purpose; see module docstring

        method = getattr(legacy, self.binding.endpoint, None)
        if method is None or not callable(method):
            raise AttributeError(f"legacy router has no endpoint {self.binding.endpoint!r}")
        self._caller = method
        return method

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        try:
            method = self._resolve()
        except AttributeError as exc:
            return ProviderResponse(error=str(exc))
        kwargs: dict[str, Any] = {}
        if request.start is not None:
            kwargs["start_date"] = str(request.start)
        if request.end is not None:
            kwargs["end_date"] = str(request.end)
        if request.instruments:
            kwargs["symbols"] = list(request.instruments)
        try:
            data = method(**kwargs)
        except TypeError:
            # Endpoints differ in signature; a positional-free retry is cheaper
            # than maintaining a per-endpoint argument table during migration.
            try:
                data = method()
            except Exception as exc:
                return ProviderResponse(error=f"{type(exc).__name__}: {exc}")
        except Exception as exc:
            return ProviderResponse(error=f"{type(exc).__name__}: {exc}")
        if not isinstance(data, pd.DataFrame):
            data = pd.DataFrame(data) if data is not None else pd.DataFrame()
        return ProviderResponse(data=data, metadata={"endpoint": self.binding.endpoint})

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (self.binding,)


class FrameProvider(Provider):
    """A provider backed by an in-memory table.

    Used by fixtures and by the legacy-file migration, so the same ingestion
    path that serves production also serves tests -- there is no second, easier
    write path that skips the gates.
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


__all__ = ["FrameProvider", "LegacyRouterProvider"]
