from __future__ import annotations

from .spi import ProviderBinding


def legacy_bindings() -> tuple[ProviderBinding, ...]:
    """Declare endpoint identity for every legacy table without importing SDKs."""
    from qdata.contracts import DEFAULT_CONTRACTS

    bindings = []
    for contract in DEFAULT_CONTRACTS.list():
        endpoint = f"get_{contract.name}"
        bindings.append(ProviderBinding(source_id=f"akshare.legacy.{endpoint}", provider_family="akshare", upstream="unknown", endpoint=endpoint, dataset=contract.name, role="authoritative", supported_fields=contract.field_names))
    # Explicit, higher-quality bindings for the initial vertical slice.
    overrides = {
        "stock_daily": ("tushare.daily", "tushare", "tushare", "daily"),
        "stock_valuation": ("tushare.daily_basic", "tushare", "tushare", "daily_basic"),
        "adj_factor": ("tushare.adj_factor", "tushare", "tushare", "adj_factor"),
        "financial_income": ("tushare.income", "tushare", "tushare", "income"),
    }
    by_dataset = {b.dataset: b for b in bindings}
    for dataset, (source_id, family, upstream, endpoint) in overrides.items():
        if dataset in by_dataset:
            old = by_dataset[dataset]
            by_dataset[dataset] = ProviderBinding(source_id=source_id, provider_family=family, upstream=upstream, endpoint=endpoint, dataset=dataset, role="authoritative", priority=10, supported_fields=old.supported_fields)
    return tuple(by_dataset[name] for name in sorted(by_dataset))


__all__ = ["legacy_bindings"]
