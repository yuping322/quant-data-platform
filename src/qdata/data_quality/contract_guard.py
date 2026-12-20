"""Fail-Fast runtime contract guard preventing silent schema/unit drift across data sources."""

from __future__ import annotations

import pandas as pd

from qdata.quality.gates import contract_gate, dataset_gate
from qdata.schemas import TABLES


class ContractViolationError(ValueError):
    """Raised immediately when a frame violates its registered qdata CacheTable contract."""


def assert_table_contract(
    table_name: str,
    frame: pd.DataFrame,
    *,
    required_override: tuple[str, ...] | None = None,
    check_unit_sanity: bool = True,
) -> pd.DataFrame:
    spec = TABLES.get_or_none(table_name)
    if spec is None:
        raise ContractViolationError(f"Unregistered qdata table contract: {table_name!r}")
    required = required_override if required_override is not None else tuple(spec.primary_key)
    cg = contract_gate(frame, required=required, primary_key=tuple(spec.primary_key))
    dg = dataset_gate(frame, partition_field=spec.partition_by)
    missing_schema = sorted(set(spec.schema.keys()) - set(frame.columns))
    reasons = list(cg.reasons) + list(dg.reasons)
    if missing_schema:
        reasons.append(f"missing canonical schema cols: {missing_schema}")
    if check_unit_sanity and table_name == "stock_valuation" and "market_cap" in frame.columns:
        vals = pd.to_numeric(frame["market_cap"], errors="coerce").dropna()
        med = float(vals.median()) if len(vals) else 0.0
        if 0 < med < 1e8:
            reasons.append(
                f"unit anomaly: stock_valuation.market_cap median={med:.2f} looks like 万元 instead of 元"
            )
    if reasons:
        raise ContractViolationError(
            f"qdata contract violation on {table_name!r}: " + "; ".join(reasons)
        )
    return frame
