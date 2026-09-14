"""Read-only qdata client. It never invokes a provider or mutates canonical data."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pandas as pd
import json

from qdata.catalog import Catalog
from qdata.contracts import ContractRegistry, DEFAULT_CONTRACTS

from .models import (
    AmbiguousInstrumentError, Coverage, DataError, DataQuery, DataResult, DataWarning, Filter,
    InvalidQueryError, ProvenanceRef, ResultStatus, UnknownDatasetError,
    UnknownFieldError, SnapshotNotFoundError,
)
from qdata.storage import CanonicalStore
from qdata.transforms import apply_adjustment


class DataClient:
    def __init__(self, root: str | Path, snapshot: str = "latest", contracts: ContractRegistry | None = None):
        self.root = Path(root)
        self.default_snapshot = snapshot
        self.contracts = contracts or DEFAULT_CONTRACTS
        self.catalog = Catalog(self.root, read_only=True)
        self.store = CanonicalStore(self.root, read_only=True)

    @property
    def resolved_snapshot_id(self) -> str | None:
        return self.catalog.resolve_snapshot(self.default_snapshot)

    def query(self, query: DataQuery) -> DataResult[pd.DataFrame]:
        contract = self.contracts.get_or_none(query.dataset)
        if contract is None:
            raise UnknownDatasetError(query.dataset)
        requested_columns = list(query.columns) if query.columns else list(contract.field_names)
        unknown = sorted(set(requested_columns) - set(contract.field_names))
        if unknown:
            raise UnknownFieldError(f"Unknown fields for {query.dataset}: {unknown}")
        for condition in query.filters:
            if condition.field not in contract.field_names:
                raise UnknownFieldError(f"Unknown filter field: {condition.field}")
        if query.knowledge_time is not None and contract.time_semantics.pit_policy == "not_applicable":
            raise InvalidQueryError(f"{query.dataset} is not a PIT dataset")

        sid = self.catalog.resolve_snapshot(query.snapshot_id if query.snapshot_id != "latest" else self.default_snapshot)
        request_id = uuid4().hex
        if not sid:
            empty = pd.DataFrame(columns=requested_columns)
            return self._result(empty, ResultStatus.MISSING, query, contract, None, request_id, warnings=(DataWarning("NO_SNAPSHOT", "No committed snapshot is available"),))
        if query.snapshot_id != "latest" and not self.catalog.snapshot_exists(sid):
            raise SnapshotNotFoundError(sid)
        partitions = self.catalog.snapshot_partitions(sid, query.dataset)
        if not partitions:
            empty = pd.DataFrame(columns=requested_columns)
            return self._result(empty, ResultStatus.EMPTY, query, contract, sid, request_id)
        frame = self.store.read_paths([str(Path(p["path"]) / "data.parquet") for p in partitions])
        if frame.empty:
            frame = pd.DataFrame(columns=requested_columns)
        frame = self._apply_query(frame, query, contract)
        adjustment_warning = None
        adjustment_algorithm = None
        if query.adjustment != "none" and query.dataset == "stock_daily":
            factor_parts = self.catalog.snapshot_partitions(sid, "adj_factor")
            if factor_parts:
                factors = self.store.read_paths([str(Path(p["path"]) / "data.parquet") for p in factor_parts])
                frame, anchor = apply_adjustment(frame, factors, query.adjustment)
                adjustment_algorithm = f"qdata.adjustment.v1:{query.adjustment}:anchor={anchor}"
            else:
                adjustment_warning = DataWarning("ADJ_FACTOR_MISSING", "adj_factor is not available in the selected snapshot")
        if requested_columns:
            for col in requested_columns:
                if col not in frame.columns:
                    frame[col] = pd.NA
            frame = frame[requested_columns]
        order = list(query.order_by) if query.order_by else [x for x in contract.primary_key if x in frame.columns]
        if order and not frame.empty:
            frame = frame.sort_values(order, kind="mergesort").reset_index(drop=True)
        if query.limit is not None:
            frame = frame.head(query.limit).reset_index(drop=True)
        status = ResultStatus.EMPTY if frame.empty else ResultStatus.COMPLETE
        warnings = (adjustment_warning,) if adjustment_warning else ()
        source_ids: list[str] = []
        for part in partitions:
            try:
                payload = json.loads((Path(part["path"]) / "provenance.json").read_text(encoding="utf-8"))
                source_ids.extend(payload.get("source_ids", []))
                if payload.get("source_id"): source_ids.append(str(payload["source_id"]))
            except (OSError, ValueError, TypeError):
                pass
        provenance = ProvenanceRef(snapshot_id=sid, dataset=query.dataset, partition_versions=tuple(p["version_id"] for p in partitions), source_ids=tuple(sorted(set(source_ids))), metadata={"adjustment_algorithm": adjustment_algorithm} if adjustment_algorithm else {})
        return DataResult(data=frame, status=(ResultStatus.PARTIAL if adjustment_warning and status is ResultStatus.COMPLETE else status), coverage=Coverage(returned_rows=len(frame)), snapshot_id=sid, contract_version=contract.version, provenance=provenance, warnings=warnings, request_id=request_id)

    def panel(
        self,
        dataset: str,
        fields: Sequence[str],
        *,
        start: date | datetime | str | None = None,
        end: date | datetime | str | None = None,
        instruments: Sequence[str] = (),
        adjustment: str = "none",
        snapshot_id: str = "latest",
    ) -> dict[str, pd.DataFrame]:
        """Read ``dataset`` and pivot it into date x symbol wide panels, one per field.

        Business-generic (not factor-specific): any consumer needing a wide
        panel instead of ``query()``'s long frame can use this. Raises
        ``ValueError`` rather than silently keeping a "last wins" row when the
        dataset does not resolve to one row per (business_time, symbol) after
        filtering — that would hide a data-quality bug rather than surface it.
        """
        contract = self.contracts.get_or_none(dataset)
        if contract is None:
            raise UnknownDatasetError(dataset)
        time_field = contract.time_semantics.business_time_field
        if not time_field:
            raise InvalidQueryError(f"{dataset} has no business_time_field; cannot build a panel")
        columns = tuple(dict.fromkeys((time_field, "symbol", *fields)))
        result = self.query(
            DataQuery(
                dataset=dataset, instruments=tuple(instruments), start=start, end=end,
                columns=columns, adjustment=adjustment, snapshot_id=snapshot_id,
            )
        )
        frame = result.data
        if frame.empty:
            empty_index = pd.DatetimeIndex([], name="date")
            return {field: pd.DataFrame(index=empty_index) for field in fields}
        frame = frame.copy()
        frame[time_field] = pd.to_datetime(frame[time_field])
        dupes = int(frame.duplicated([time_field, "symbol"]).sum())
        if dupes:
            raise ValueError(
                f"{dataset} has {dupes} duplicate ({time_field}, symbol) rows; "
                "cannot build an unambiguous panel"
            )
        panels: dict[str, pd.DataFrame] = {}
        for field in fields:
            wide = frame.pivot(index=time_field, columns="symbol", values=field)
            wide = wide.sort_index()
            wide.index.name = "date"
            panels[field] = wide
        return panels

    def _apply_query(self, frame: pd.DataFrame, query: DataQuery, contract: Any) -> pd.DataFrame:
        out = frame
        if query.instruments:
            candidates = [c for c in ("instrument_id", "symbol", "code", "ts_code", "ticker") if c in out.columns]
            if not candidates:
                return out.iloc[0:0]
            instrument_values = [str(x) for x in query.instruments]
            if "instrument_id" in candidates:
                # Resolve provider aliases only when the master contains one; canonical IDs pass through.
                try:
                    resolved = []
                    with self.catalog._connect(read_only=True) as conn:
                        for value in instrument_values:
                            rows = conn.execute("SELECT instrument_id FROM instrument_alias WHERE alias=? AND (provider='canonical' OR provider IS NULL)", [value]).fetchall()
                            ids = {str(row[0]) for row in rows}
                            if len(ids) > 1:
                                raise AmbiguousInstrumentError(f"Alias {value!r} resolves to multiple instruments")
                            resolved.extend(ids or {value})
                    instrument_values.extend(resolved)
                except AmbiguousInstrumentError:
                    raise
                except Exception:
                    pass
            mask = pd.Series(False, index=out.index)
            for col in candidates:
                mask |= out[col].astype(str).isin(instrument_values)
            out = out.loc[mask]
        time_field = contract.time_semantics.business_time_field
        if time_field and time_field in out.columns:
            values = pd.to_datetime(out[time_field], errors="coerce")
            if query.start is not None:
                out = out.loc[values.loc[out.index] >= pd.Timestamp(query.start)]
                values = values.loc[out.index]
            if query.end is not None:
                out = out.loc[values.loc[out.index] <= pd.Timestamp(query.end)]
        for condition in query.filters:
            if condition.field not in out.columns:
                continue
            series = out[condition.field]
            op = condition.op
            if op == "eq": mask = series == condition.value
            elif op == "ne": mask = series != condition.value
            elif op == "lt": mask = series < condition.value
            elif op == "lte": mask = series <= condition.value
            elif op == "gt": mask = series > condition.value
            elif op == "gte": mask = series >= condition.value
            elif op == "in": mask = series.isin(list(condition.value))
            elif op == "between": mask = series.between(condition.value[0], condition.value[1])
            else: mask = series.isna() if condition.value in (None, True) else series.notna()
            out = out.loc[mask]
        available = contract.time_semantics.available_at_field
        if query.knowledge_time is not None and available and available in out.columns:
            out = out.loc[pd.to_datetime(out[available], errors="coerce") <= pd.Timestamp(query.knowledge_time)]
        return out.reset_index(drop=True)

    def _result(self, frame: pd.DataFrame, status: ResultStatus, query: DataQuery, contract: Any, sid: str | None, request_id: str, partition_versions: tuple[str, ...] = (), warnings: tuple[DataWarning, ...] = (), errors: tuple[DataError, ...] = ()) -> DataResult[pd.DataFrame]:
        return DataResult(data=frame, status=status, coverage=Coverage(returned_rows=len(frame)), snapshot_id=sid or "", contract_version=contract.version, provenance=ProvenanceRef(snapshot_id=sid or "", dataset=query.dataset, partition_versions=partition_versions), warnings=warnings, errors=errors, request_id=request_id)

    class _Market:
        def __init__(self, client): self.client = client
        def daily(self, **kwargs): return self.client.query(DataQuery(dataset="stock_daily", **kwargs))

    class _Financial:
        def __init__(self, client): self.client = client
        def income(self, **kwargs): return self.client.query(DataQuery(dataset="financial_income", **kwargs))

    class _Reference:
        def __init__(self, client): self.client = client
        def calendar(self, **kwargs): return self.client.query(DataQuery(dataset="trading_calendar", **kwargs))

    @property
    def market(self): return self._Market(self)
    @property
    def financial(self): return self._Financial(self)
    @property
    def reference(self): return self._Reference(self)


def open_client(root: str | Path, snapshot: str = "latest", **kwargs: Any) -> DataClient:
    return DataClient(root, snapshot=snapshot, **kwargs)


__all__ = ["DataClient", "open_client"]
