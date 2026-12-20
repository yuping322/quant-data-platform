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

    missing_schema = sorted(set(spec.schema.keys()) - set(frame.columns))
    reasons: list[str] = []
    if missing_schema:
        reasons.append(f"missing canonical schema cols: {missing_schema}")

    # Multi-stage Tushare dividend logs legitimately include un-implemented proposals (ex_date=NaT).
    # Enforce strict PK & partition gate on implemented rows while keeping full proposal history.
    if table_name == "dividend" and "div_proc" in frame.columns and "ex_date" in frame.columns:
        eval_frame = frame[frame["ex_date"].notna()].copy()
        if not eval_frame.empty:
            eval_frame = eval_frame.drop_duplicates(subset=list(spec.primary_key), keep="last")
        required = required_override if required_override is not None else ("symbol",)
        cg = contract_gate(
            eval_frame if not eval_frame.empty else frame,
            required=required,
            primary_key=tuple(spec.primary_key) if not eval_frame.empty else None,
        )
        dg = dataset_gate(
            eval_frame if not eval_frame.empty else frame,
            partition_field=spec.partition_by if not eval_frame.empty else None,
        )
    else:
        required = required_override if required_override is not None else tuple(spec.primary_key)
        cg = contract_gate(frame, required=required, primary_key=tuple(spec.primary_key))
        dg = dataset_gate(frame, partition_field=spec.partition_by)

    reasons.extend(cg.reasons)
    reasons.extend(dg.reasons)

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
