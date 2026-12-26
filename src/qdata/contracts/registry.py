"""Declarative contract registry backed by ``builtin_tables.json`` (zero legacy dependency)."""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path

from .models import DatasetContract, contract_from_spec
from .overlay import apply_overlay

_BUILTIN_TABLES_PATH = Path(__file__).with_name("builtin_tables.json")


class ContractRegistry:
    def __init__(self, contracts: Iterable[DatasetContract] = ()):
        self._contracts = {c.name: c for c in contracts}

    @classmethod
    def from_builtin(cls, path: Path | None = None) -> ContractRegistry:
        """Load the canonical built-in table contracts and apply curated semantics."""
        specs = json.loads((path or _BUILTIN_TABLES_PATH).read_text(encoding="utf-8"))
        return cls(apply_overlay(contract_from_spec(spec)) for spec in specs)

    @classmethod
    def from_legacy_tables(cls) -> ContractRegistry:
        """Compatibility alias for :meth:`from_builtin`."""
        return cls.from_builtin()

    def register(self, contract: DatasetContract) -> None:
        self._contracts[contract.name] = contract

    def get(self, name: str) -> DatasetContract:
        return self._contracts[name]

    def get_or_none(self, name: str) -> DatasetContract | None:
        return self._contracts.get(name)

    def list(self) -> tuple[DatasetContract, ...]:
        return tuple(self._contracts[name] for name in sorted(self._contracts))

    def __len__(self) -> int:
        return len(self._contracts)


DEFAULT_CONTRACTS = ContractRegistry.from_builtin()
__all__ = ["DEFAULT_CONTRACTS", "ContractRegistry"]
