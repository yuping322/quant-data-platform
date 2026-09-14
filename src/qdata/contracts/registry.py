from __future__ import annotations

from collections.abc import Iterable

from .models import DatasetContract, contract_from_cache_table
from .overlay import apply_overlay


class ContractRegistry:
    def __init__(self, contracts: Iterable[DatasetContract] = ()):
        self._contracts = {c.name: c for c in contracts}

    @classmethod
    def from_legacy_tables(cls) -> "ContractRegistry":
        # Importing schemas is intentionally allowed; it has no provider/network side effects.
        from qdata.schemas import TABLES

        # Mechanical projection first, curated semantics on top; the overlay
        # never adds a field the legacy table does not have.
        return cls(
            apply_overlay(contract_from_cache_table(t)) for t in TABLES.list_all().values()
        )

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


DEFAULT_CONTRACTS = ContractRegistry.from_legacy_tables()
__all__ = ["ContractRegistry", "DEFAULT_CONTRACTS"]
