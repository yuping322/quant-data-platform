"""Read-only qdata client.

The client never imports a provider SDK, never opens a socket and never writes
to the canonical store.  Everything it returns is bound to one committed
snapshot, and every gap between the request and that snapshot is reported rather
than smoothed over.
"""
from __future__ import annotations

import json
import logging
import math
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
import pandas as pd

from qdata.catalog import Catalog, is_temporal_partition
from qdata.contracts import DEFAULT_CONTRACTS, ContractRegistry
from qdata.contracts.overlay import SHAREHOLDER_DISCLOSURES
from qdata.storage import CanonicalStore, normalize_root_path
from qdata.time_utils import _is_int_yyyymmdd, parse_date_series
from qdata.transforms import as_of
from qdata.transforms.adjustment import adjustment_with_coverage
from qdata.transforms.pit import _normalize_pit_timestamps

from .coverage import CoverageResolver, missing_fields, missing_instruments
from .models import (
    AmbiguousInstrumentError,
    Coverage,
    DataQuery,
    DataResult,
    DataWarning,
    InvalidQueryError,
    ProvenanceRef,
    ResultStatus,
    SnapshotNotFoundError,
    UnknownDatasetError,
    UnknownFieldError,
    _date_only,
)
from .publication import snapshot_selector

logger = logging.getLogger(__name__)

# Columns that may carry an instrument identifier, most canonical first.
_INSTRUMENT_COLUMNS = (
    "instrument_id",
    "symbol",
    "etf_code",
    "index_code",
    "fund_code",
    "underlying_code",
    "bond_code",
    "lof_code",
    "code",
    "ts_code",
    "ticker",
)

# Deterministic tie-breaker columns for same-day multi-version PIT rows.
_PIT_TIE_BREAKER_COLUMNS = (
    "published_at",
    "f_ann_date",
    "update_flag",
    "observed_at",
    "committed_at",
)

# Warnings that mean the caller did not get what they asked for.  These
# downgrade the status; COVERAGE_UNVERIFIED does not, because "we could not
# check" is a caveat rather than a known gap.
_DEGRADING = frozenset({"ADJ_FACTOR_MISSING", "ADJ_FACTOR_UNUSABLE", "PARTITION_UNREADABLE"})


class DataClient:
    def __init__(
        self,
        root: str | Path,
        snapshot: str = "latest",
        contracts: ContractRegistry | None = None,
    ):
        self.root = normalize_root_path(root)
        self.default_snapshot = snapshot_selector(snapshot)
        self.contracts = contracts or DEFAULT_CONTRACTS
        self.catalog = Catalog(self.root, read_only=True)
        self.store = CanonicalStore(self.root, read_only=True)
        self._coverage = CoverageResolver(self.catalog, self.store)

    @property
    def resolved_snapshot_id(self) -> str | None:
        return self.catalog.resolve_snapshot(self.default_snapshot)

    def snapshot(self, snapshot_id: str) -> DataClient:
        """Pin every subsequent read to one snapshot."""
        if snapshot_id != "latest" and not self.catalog.snapshot_exists(snapshot_id):
            raise SnapshotNotFoundError(snapshot_id)
        return DataClient(self.root, snapshot=snapshot_id, contracts=self.contracts)

    def datasets(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.contracts.list())

    # ------------------------------------------------------------------- query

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
        for field_name in query.order_by:
            if field_name not in contract.field_names:
                raise UnknownFieldError(f"Unknown order_by field: {field_name}")

        pit = contract.time_semantics
        if query.knowledge_time is not None and pit.pit_policy == "not_applicable":
            raise InvalidQueryError(
                f"{query.dataset} declares no point-in-time semantics; knowledge_time is not answerable"
            )
        if pit.pit_policy == "required" and query.knowledge_time is None and not query.all_revisions:
            # Returning every revision of a restated report as if it were one
            # observation is exactly the future-leak this contract exists to stop.
            raise InvalidQueryError(
                f"{query.dataset} is point-in-time; pass knowledge_time=... "
                "or all_revisions=True to read every revision deliberately"
            )

        request_id = uuid4().hex
        sid = self.catalog.resolve_snapshot(
            query.snapshot_id if query.snapshot_id != "latest" else self.default_snapshot
        )
        if not sid:
            return self._empty(
                query, contract, None, request_id, requested_columns, ResultStatus.MISSING,
                warnings=(DataWarning("NO_SNAPSHOT", "No committed snapshot is available"),),
            )
        if not self.catalog.snapshot_exists(sid):
            raise SnapshotNotFoundError(sid)

        all_values = self.catalog.snapshot_partition_values(sid, query.dataset)
        if not all_values:
            return self._empty(
                query, contract, sid, request_id, requested_columns, ResultStatus.MISSING,
                warnings=(
                    DataWarning(
                        "DATASET_NOT_PUBLISHED",
                        f"{query.dataset} has no partition in {sid}",
                    ),
                ),
            )

        # Prune before reading only when temporal partitions match the business_time_field
        # (so cross-year/cross-partition restatements keyed by disclosure date are never pruned).
        prunable = (
            bool(contract.partition_spec)
            and contract.partition_spec == contract.time_semantics.business_time_field
            and all(is_temporal_partition(v) for v in all_values)
        )
        partitions = self.catalog.snapshot_partitions(
            sid,
            query.dataset,
            partition_min=_day(query.start) if prunable and query.start is not None else None,
            partition_max=_day(query.end) if prunable and query.end is not None else None,
        )

        warnings: list[DataWarning] = []
        read_columns = self._read_columns(requested_columns, query, contract)
        read = self.store.read_paths([p["path"] for p in partitions], columns=read_columns)
        if read.missing:
            # A registered partition whose payload is gone is a gap, never a
            # silently shorter answer.
            warnings.append(
                DataWarning(
                    "PARTITION_UNREADABLE",
                    f"{len(read.missing)} registered partition(s) could not be read",
                    {"partitions": list(read.missing[:20])},
                )
            )
        raw_frame = read.frame
        # Legacy FullA column names are resolved only within this contract.
        # Never fill an unavailable announcement from the reporting period.
        for field in contract.fields:
            for alias in field.aliases:
                if alias in raw_frame and alias not in contract.field_names:
                    if field.name not in raw_frame:
                        raw_frame = raw_frame.rename(columns={alias: field.name})
                    else:
                        raw_frame[field.name] = raw_frame[field.name].fillna(raw_frame[alias])
        observed_dates = self._observed_dates(raw_frame, query, contract)
        aliases = (
            self._resolve_aliases(query.instruments)
            if query.instruments and "instrument_id" in raw_frame else {}
        )
        frame, instrument_frame = self._apply_query_with_coverage(raw_frame, query, contract, aliases)

        adjustment_algorithm = None
        if query.adjustment != "none":
            frame, adjustment_algorithm, adj_warning = self._adjust(frame, query, contract, sid)
            if adj_warning:
                warnings.append(adj_warning)

        ordered_frame = self._order_and_limit(frame, query, contract)
        frame = self._project(ordered_frame, requested_columns)

        coverage = self._coverage_report(
            sid=sid, query=query, contract=contract, frame=frame,
            present=[p["partition_value"] for p in partitions],
            requested_columns=requested_columns, unreadable=len(read.missing),
            instrument_frame=instrument_frame, aliases=aliases,
            observed_dates=observed_dates,
        )
        if coverage.method == "unverified" and (query.start is not None or query.end is not None):
            warnings.append(
                DataWarning(
                    "COVERAGE_UNVERIFIED",
                    "No applicable daily calendar check for this dataset and partition range",
                )
            )

        status = self._status(frame, coverage, warnings=tuple(warnings))
        provenance = ProvenanceRef(
            snapshot_id=sid,
            dataset=query.dataset,
            partition_versions=tuple(p["version_id"] for p in partitions),
            source_ids=self._source_ids(partitions),
            algorithm_version=adjustment_algorithm,
        )
        return DataResult(
            data=frame, status=status, coverage=coverage, snapshot_id=sid,
            contract_version=contract.version, provenance=provenance,
            warnings=tuple(warnings), request_id=request_id,
        )

    # --------------------------------------------------------------- internals

    def _read_columns(self, requested: list[str], query: DataQuery, contract: Any) -> tuple[str, ...] | None:
        """Columns to pull from Parquet: the projection plus everything we filter/PIT-sort on."""
        if not query.columns:
            return None
        needed = set(requested)
        needed |= {c.field for c in query.filters}
        needed |= set(_INSTRUMENT_COLUMNS)
        needed |= set(_PIT_TIE_BREAKER_COLUMNS)
        for attr in (
            "business_time_field",
            "event_time_field",
            "available_at_field",
            "published_at_field",
            "observed_at_field",
            "committed_at_field",
        ):
            value = getattr(contract.time_semantics, attr, None)
            if value:
                needed.add(value)
        needed |= set(contract.storage_key)
        needed |= set(query.order_by)
        if query.adjustment != "none":
            needed |= set(contract.adjustment_policy.adjusted_fields)
        columns = needed & set(contract.field_names)
        aliases = {a for f in contract.fields if f.name in columns for a in f.aliases}
        return tuple(sorted(columns | aliases))

    def _apply_query(self, frame: pd.DataFrame, query: DataQuery, contract: Any) -> pd.DataFrame:
        out, _ = self._apply_query_with_coverage(frame, query, contract)
        return out

    def _apply_query_with_coverage(
        self, frame: pd.DataFrame, query: DataQuery, contract: Any, aliases: dict[str, str] | None = None
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Execute query predicates in provably PIT-safe order.

        Safe predicate pushdown invariant:
        When PIT version selection (deduplication by ``business_key``) is active,
        a predicate commutes with ``as_of(business_key, available_at, knowledge_time)``
        if and only if it depends exclusively on columns in ``business_key`` (which
        excludes ``available_at`` and all business metric columns).

        Execution order:
        1. Validate ``available_at`` column presence (fail closed before filters can empty).
        2. Safe key-only pushdown (instruments / business_time / filters strictly in business_key).
        3. PIT version selection (``_apply_pit``).
        4. Remaining scope filters (non-key instruments / business_time).
        5. Capture ``instrument_frame`` for coverage (before business value filters & limit).
        6. Remaining business filters (``query.filters`` not in business_key).
        """
        out = frame
        if out.empty:
            return out, out

        available = contract.time_semantics.available_at_field
        pit_active = query.knowledge_time is not None and bool(available)
        if pit_active and available not in out.columns:
            # The contract promises PIT but the partition does not carry the
            # field; answering anyway would be a silent leak.
            raise InvalidQueryError(
                f"{query.dataset} requires {available!r} for point-in-time reads but the "
                "published partitions do not contain it"
            )

        pit_dedup = pit_active and not query.all_revisions
        business_key = [k for k in contract.business_key if k in out.columns]
        pushdown_keys = set(business_key) if pit_dedup else set(out.columns)

        semantics = contract.time_semantics
        time_field = semantics.business_time_field or semantics.event_time_field
        inst_candidates = [c for c in _INSTRUMENT_COLUMNS if c in out.columns]
        push_instruments = bool(
            query.instruments and inst_candidates and set(inst_candidates).issubset(pushdown_keys)
        )
        push_time = bool(
            time_field
            and time_field in out.columns
            and (query.start is not None or query.end is not None)
            and time_field in pushdown_keys
        )

        pre_pit_filters = [c for c in query.filters if c.field in pushdown_keys]
        post_pit_filters = [c for c in query.filters if c.field not in pushdown_keys]

        # 1. Provably safe key-only pushdown before PIT selection.
        if push_instruments:
            out = self._filter_instruments(out, query.instruments, aliases)
        if push_time and not out.empty:
            out = self._filter_business_time(out, time_field, query.start, query.end)
        for condition in pre_pit_filters:
            if out.empty:
                break
            if condition.field not in out.columns:
                out = out.iloc[:0]
                break
            out = out.loc[_mask(out[condition.field], condition.op, condition.value)]

        # 2. Point-in-time version selection (or as-of revision cutoff when all_revisions=True).
        if not out.empty:
            out = self._apply_pit(out, query, contract)

        # 3. Any scope filters that were not provably safe to push before PIT.
        if query.instruments and not push_instruments and not out.empty:
            out = self._filter_instruments(out, query.instruments, aliases)
        if (
            time_field
            and time_field in out.columns
            and (query.start is not None or query.end is not None)
            and not push_time
            and not out.empty
        ):
            out = self._filter_business_time(out, time_field, query.start, query.end)

        # Snapshot instrument presence before business value filters and limit so
        # valid instruments excluded by value predicates or limit are not misreported as missing.
        instrument_frame = out

        # 4. Business value filters (e.g. net_profit > 95) strictly AFTER PIT selection.
        for condition in post_pit_filters:
            if out.empty:
                break
            if condition.field not in out.columns:
                out = out.iloc[:0]
                break
            out = out.loc[_mask(out[condition.field], condition.op, condition.value)]

        return out.reset_index(drop=True), instrument_frame

    @staticmethod
    def _filter_business_time(
        frame: pd.DataFrame, time_field: str, start: Any, end: Any
    ) -> pd.DataFrame:

        out = frame
        if start is not None and not out.empty:
            values, start_ts = _normalize_pit_timestamps(out[time_field], start)
            out = out.loc[(values >= start_ts).fillna(False)]
        if end is not None and not out.empty:
            values, end_ts = _normalize_pit_timestamps(out[time_field], end)
            # A date denotes the entire Shanghai day, including subsecond
            # observations. An explicit timestamp remains an exact bound.
            within = values < end_ts + pd.Timedelta(days=1) if _date_only(end) else values <= end_ts
            out = out.loc[within.fillna(False)]
        return out

    def _apply_pit(self, frame: pd.DataFrame, query: DataQuery, contract: Any) -> pd.DataFrame:
        available = contract.time_semantics.available_at_field
        if query.knowledge_time is None or not available:
            return frame
        if available not in frame.columns:
            # The contract promises PIT but the partition does not carry the
            # field; answering anyway would be a silent leak.
            raise InvalidQueryError(
                f"{query.dataset} requires {available!r} for point-in-time reads but the "
                "published partitions do not contain it"
            )
        if query.dataset in {"stock_valuation", "etf_share_flow"}:
            # A date denotes the completed Shanghai day. Intraday cuts
            # must also respect the dataset's local release hour.
            value = query.knowledge_time
            if not _date_only(value):
                hour = 16 if query.dataset == "stock_valuation" else 8
                values, cutoff = _normalize_pit_timestamps(frame[available], value)
                frame = frame.loc[values + pd.Timedelta(hours=hour) <= cutoff]
        if query.dataset in SHAREHOLDER_DISCLOSURES:
            # Older imports may report a publication before the holdings were measured.
            # Retain those records for raw inspection only, never for a dated decision.
            if "report_date" not in frame:
                raise InvalidQueryError(f"{query.dataset} requires report_date for point-in-time reads")
            valid = parse_date_series(frame[available]).ge(parse_date_series(frame["report_date"]))
            frame = frame.loc[valid]
        if query.all_revisions:
            # Caller explicitly asked for all revisions known as of knowledge_time.
            return as_of(frame, query.knowledge_time, available_at=available, business_key=())
        # Keep the latest revision known at knowledge_time, one row per business key.
        business_key = [k for k in contract.business_key if k in frame.columns]
        tie_breakers: list[str] = []
        for attr in ("published_at_field", "observed_at_field", "committed_at_field"):
            col = getattr(contract.time_semantics, attr, None)
            if col and col != available and col not in tie_breakers:
                tie_breakers.append(col)
        for col in _PIT_TIE_BREAKER_COLUMNS:
            if col != available and col not in tie_breakers:
                tie_breakers.append(col)
        return as_of(
            frame,
            query.knowledge_time,
            available_at=available,
            business_key=business_key,
            tie_breakers=tie_breakers,
        )

    def _filter_instruments(
        self, frame: pd.DataFrame, instruments: tuple[str, ...], aliases: dict[str, str] | None = None
    ) -> pd.DataFrame:
        candidates = [c for c in _INSTRUMENT_COLUMNS if c in frame.columns]
        if not candidates:
            return frame.iloc[0:0]
        wanted = {str(x) for x in instruments}
        if "instrument_id" in candidates:
            mapping = aliases if aliases is not None else self._resolve_aliases(instruments)
            wanted.update(mapping.values())
        wanted_upper = {w.upper() for w in wanted}
        mask = pd.Series(False, index=frame.index)
        for col in candidates:
            mask |= frame[col].notna() & frame[col].astype(str).str.upper().isin(wanted_upper)
        return frame.loc[mask]

    def _resolve_aliases(self, instruments: tuple[str, ...]) -> dict[str, str]:
        """Map caller aliases onto canonical instrument ids, refusing ambiguity."""
        from qdata.reference import InstrumentMaster

        try:
            master = InstrumentMaster.attach(self.catalog)
        except (FileNotFoundError, RuntimeError) as exc:
            logger.debug("InstrumentMaster unavailable for alias resolution: %s", exc)
            return {}
        resolved: dict[str, str] = {}
        for alias in instruments:
            try:
                resolved[str(alias)] = master.resolve(str(alias))
            except AmbiguousInstrumentError:
                raise
            except KeyError:
                continue
        return resolved

    def _adjust(
        self, frame: pd.DataFrame, query: DataQuery, contract: Any, sid: str
    ) -> tuple[pd.DataFrame, str | None, DataWarning | None]:
        policy = contract.adjustment_policy
        if query.adjustment not in policy.supported:
            raise InvalidQueryError(
                f"{query.dataset} does not support adjustment={query.adjustment!r}; "
                f"supported: {policy.supported}"
            )
        if not policy.factor_dataset:
            return frame, None, None
        if frame.empty:
            return frame, None, None
        date_col = contract.time_semantics.business_time_field or "date"
        # Read a snapshot-wide factor projection, even when the query selects
        # one day and requests only close. Never splice two differently scaled
        # factor series for the same instrument.
        factors = pd.DataFrame()
        unreadable = 0
        if "adj_factor" in contract.field_names:
            parts = self.catalog.snapshot_partitions(sid, query.dataset)
            inline = self.store.read_paths(
                [p["path"] for p in parts],
                columns=(*_INSTRUMENT_COLUMNS, date_col, "adj_factor"),
            )
            unreadable += len(inline.missing)
            if "adj_factor" in inline.frame:
                values = pd.to_numeric(inline.frame.adj_factor, errors="coerce")
                factors = inline.frame.loc[values.gt(0) & np.isfinite(values)]
        unresolved = set()
        if "etf_code" in frame and "etf_code" in factors:
            unresolved = set(frame.etf_code.dropna()) - set(factors.etf_code.dropna())
        if factors.empty or unresolved:
            parts = self.catalog.snapshot_partitions(sid, policy.factor_dataset)
            external = self.store.read_paths([p["path"] for p in parts])
            unreadable += len(external.missing)
            if factors.empty:
                factors = external.frame
            elif "symbol" in external.frame:
                extra = external.frame.loc[external.frame.symbol.isin(unresolved)]
                if not extra.empty:
                    factors = pd.concat(
                        [factors, extra.rename(columns={"symbol": "etf_code"})], ignore_index=True
                    )
        adjusted, anchor, missing = adjustment_with_coverage(
            frame, factors, query.adjustment, date_col=date_col, fields=policy.adjusted_fields,
        )
        if anchor is None or unreadable or missing:
            code = "ADJ_FACTOR_MISSING" if factors.empty or missing else "ADJ_FACTOR_UNUSABLE"
            return adjusted, None, DataWarning(
                code,
                "Factor coverage is incomplete; prices without usable factors are null",
                {"instruments": missing, "unreadable_partitions": unreadable},
            )
        warning: DataWarning | None = None
        if (
            query.adjustment == "qfq"
            and query.end is not None
            and anchor > _day(query.end)
        ):
            warning = DataWarning(
                "QFQ_SNAPSHOT_ANCHOR_AHEAD_OF_END",
                f"qfq anchored on snapshot max date {anchor} (> query.end={_day(query.end)}); "
                "use adjustment='hfq' for strictly causal PIT research",
            )
        return adjusted, f"qdata.adjustment.v1:{query.adjustment}:anchor={anchor}", warning

    @staticmethod
    def _project(frame: pd.DataFrame, requested: list[str]) -> pd.DataFrame:
        if not requested:
            return frame
        out = frame.copy()
        for col in requested:
            if col not in out.columns:
                out[col] = pd.NA
        return out[requested]

    @staticmethod
    def _order_and_limit(frame: pd.DataFrame, query: DataQuery, contract: Any) -> pd.DataFrame:
        order = (
            [c for c in query.order_by if c in frame.columns]
            if query.order_by
            else [k for k in contract.storage_key if k in frame.columns]
        )
        out = frame
        if order and not out.empty:
            out = out.sort_values(order, kind="mergesort").reset_index(drop=True)
        if query.limit is not None:
            out = out.head(query.limit).reset_index(drop=True)
        return out.reset_index(drop=True)

    @staticmethod
    def _observed_dates(frame: pd.DataFrame, query: DataQuery, contract: Any) -> tuple[str, ...]:
        semantics = contract.time_semantics
        time_field = semantics.business_time_field or semantics.event_time_field
        if frame.empty or not time_field or time_field not in frame.columns:
            return ()
        from qdata.transforms.pit import _parse_pit_series

        parsed = _parse_pit_series(frame[time_field]).dropna()
        if getattr(parsed.dt, "tz", None) is not None:
            parsed = parsed.dt.tz_convert("Asia/Shanghai")
        # Many symbols share the exact same session timestamp. Deduplicate
        # after timezone conversion and before formatting millions of rows.
        return tuple(sorted({ts.strftime("%Y-%m-%d") for ts in parsed.drop_duplicates()}))

    def _coverage_report(
        self, *, sid: str, query: DataQuery, contract: Any, frame: pd.DataFrame,
        present: list[str], requested_columns: list[str], unreadable: int,
        instrument_frame: pd.DataFrame | None = None,
        observed_dates: tuple[str, ...] = (),
        aliases: dict[str, str] | None = None,
    ) -> Coverage:
        partition_coverage = self._coverage.partitions(
            snapshot_id=sid, dataset=query.dataset, contract=contract,
            start=query.start, end=query.end, present=present,
            observed_dates=observed_dates,
        )
        inst_src = instrument_frame if instrument_frame is not None else frame
        return Coverage(
            requested_start=_day(query.start) if query.start is not None else None,
            requested_end=_day(query.end) if query.end is not None else None,
            returned_rows=len(frame),
            expected_rows=None,
            expected_partitions=len(partition_coverage.expected) or None,
            present_partitions=len(partition_coverage.present),
            missing_partitions=partition_coverage.missing,
            missing_instruments=missing_instruments(
                inst_src, query.instruments, _INSTRUMENT_COLUMNS, aliases
            ),
            missing_fields=missing_fields(frame, tuple(requested_columns)),
            method="unverified" if unreadable else partition_coverage.method,
        )

    @staticmethod
    def _status(
        frame: pd.DataFrame, coverage: Coverage, *, warnings: tuple[DataWarning, ...]
    ) -> ResultStatus:
        gaps = (
            bool(coverage.missing_partitions)
            or bool(coverage.missing_instruments)
            or any(w.code in _DEGRADING for w in warnings)
        )
        if frame.empty:
            # An empty answer is authoritative only when nothing is known to be missing.
            return ResultStatus.PARTIAL if gaps else ResultStatus.EMPTY
        return ResultStatus.PARTIAL if gaps else ResultStatus.COMPLETE

    def _source_ids(self, partitions: list[dict[str, Any]]) -> tuple[str, ...]:
        found: set[str] = set()
        for part in partitions:
            try:
                resolved = self.store.resolve_path(part["path"])
                payload = json.loads((resolved / "provenance.json").read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError) as exc:
                logger.warning("Failed to read provenance.json for partition %s: %s", part.get("path"), exc)
                continue
            found |= {str(x) for x in payload.get("source_ids", [])}
            if payload.get("source_id"):
                found.add(str(payload["source_id"]))
        return tuple(sorted(found))

    def _empty(
        self, query: DataQuery, contract: Any, sid: str | None, request_id: str,
        columns: list[str], status: ResultStatus, warnings: tuple[DataWarning, ...] = (),
    ) -> DataResult[pd.DataFrame]:
        return DataResult(
            data=pd.DataFrame(columns=columns),
            status=status,
            coverage=Coverage(
                requested_start=_day(query.start) if query.start is not None else None,
                requested_end=_day(query.end) if query.end is not None else None,
                method="unverified",
            ),
            snapshot_id=sid or "",
            contract_version=contract.version,
            provenance=ProvenanceRef(snapshot_id=sid or "", dataset=query.dataset),
            warnings=warnings,
            request_id=request_id,
        )

    # ------------------------------------------------------------- thin facades

    class _Domain:
        def __init__(self, client: DataClient, mapping: dict[str, str]):
            self._client, self._mapping = client, mapping

        def __getattr__(self, name: str):
            if name not in self._mapping:
                raise AttributeError(name)
            dataset = self._mapping[name]

            def call(**kwargs: Any) -> DataResult[pd.DataFrame]:
                return self._client.query(DataQuery(dataset=dataset, **kwargs))

            return call

    @property
    def market(self) -> DataClient._Domain:
        return self._Domain(
            self,
            {"daily": "stock_daily", "valuation": "stock_valuation", "adj_factor": "adj_factor"},
        )

    @property
    def financial(self) -> DataClient._Domain:
        return self._Domain(
            self,
            {"income": "financial_income", "balance": "financial_balance",
             "cashflow": "financial_cashflow", "indicators": "finance_indicators"},
        )

    @property
    def reference(self) -> DataClient._Domain:
        return self._Domain(self, {"calendar": "trading_calendar", "instruments": "stock_info"})


def _mask(series: pd.Series, op: str, value: Any) -> pd.Series:
    if op == "eq":
        mask = series == value
    elif op == "ne":
        mask = series != value
    elif op == "lt":
        mask = series < value
    elif op == "lte":
        mask = series <= value
    elif op == "gt":
        mask = series > value
    elif op == "gte":
        mask = series >= value
    elif op == "in":
        mask = series.isin(list(value))
    elif op == "between":
        mask = series.between(value[0], value[1])
    else:
        mask = series.isna() if value in (None, True) else series.notna()
    return mask.fillna(False).astype(bool)


def _day(value: Any) -> str:
    if isinstance(value, bool):
        raise ValueError(f"invalid date value: {value!r}")
    if isinstance(value, (int, np.integer, float, np.floating)):
        if isinstance(value, (float, np.floating)) and not math.isfinite(float(value)):
            raise ValueError(f"invalid date value: {value!r}")
        if _is_int_yyyymmdd(value):
            iv = int(float(value))
            return f"{iv // 10000:04d}-{(iv // 100) % 100:02d}-{iv % 100:02d}"
        raise ValueError(f"invalid date value: {value!r}")
    ts = pd.Timestamp(value)
    if pd.isna(ts):
        raise ValueError(f"invalid date value: {value!r}")
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Shanghai")
    return ts.strftime("%Y-%m-%d")


def open_client(
    root: str | Path | None = None,
    snapshot: str = "latest",
    **kwargs: Any,
) -> DataClient:
    resolved = normalize_root_path(root, allow_env=True)
    return DataClient(resolved, snapshot=snapshot, **kwargs)


__all__ = ["DataClient", "open_client"]
