"""Provider SPI. Providers return responses; they never write canonical storage."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Literal, Protocol


ProviderRole = Literal["authoritative", "supplement", "verification", "emergency"]


@dataclass(frozen=True)
class ProviderBinding:
    source_id: str
    provider_family: str
    upstream: str
    endpoint: str
    dataset: str
    role: ProviderRole = "authoritative"
    priority: int = 100
    field_map: dict[str, str] = field(default_factory=dict)
    converters: dict[str, str] = field(default_factory=dict)
    request_shape: str = "dataset_range"
    supported_markets: tuple[str, ...] = ()
    supported_fields: tuple[str, ...] = ()
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    version: str = "1.0.0"


@dataclass(frozen=True)
class ProviderRequest:
    dataset: str
    instruments: tuple[str, ...] = ()
    start: date | datetime | None = None
    end: date | datetime | None = None
    columns: tuple[str, ...] = ()
    parameters: dict[str, Any] = field(default_factory=dict)
    request_id: str = ""


@dataclass
class ProviderResponse:
    data: Any = None
    raw: bytes | str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    status_code: int | None = None
    error: str | None = None


class Provider(Protocol):
    def fetch(self, request: ProviderRequest) -> ProviderResponse: ...
    def capabilities(self) -> tuple[ProviderBinding, ...]: ...


__all__ = ["Provider", "ProviderBinding", "ProviderRequest", "ProviderResponse", "ProviderRole"]
