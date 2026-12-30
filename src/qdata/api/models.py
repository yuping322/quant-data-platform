"""Stable, provider-independent query and result contracts."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from typing import Any, Generic, Literal, TypeVar
from uuid import uuid4

from qdata.time_utils import SHANGHAI_TZ, _is_int_yyyymmdd


class ResultStatus(str, Enum):
    COMPLETE = "COMPLETE"
    PARTIAL = "PARTIAL"
    EMPTY = "EMPTY"
    MISSING = "MISSING"
    FAILED = "FAILED"
    UNSUPPORTED = "UNSUPPORTED"


FilterOperator = Literal["eq", "ne", "lt", "lte", "gt", "gte", "in", "between", "is_null"]


@dataclass(frozen=True)
class Filter:
    field: str
    op: FilterOperator
    value: Any = None

    def __post_init__(self) -> None:
        if self.op not in {"eq", "ne", "lt", "lte", "gt", "gte", "in", "between", "is_null"}:
            raise ValueError(f"Unsupported filter operator: {self.op}")
        if self.op == "between" and (not isinstance(self.value, (tuple, list)) or len(self.value) != 2):
            raise ValueError("between filter requires exactly two values")
        if self.op == "in" and not isinstance(self.value, (tuple, list, set, frozenset)):
            raise ValueError("in filter requires a sequence")


@dataclass(frozen=True)
class DataQuery:
    dataset: str
    instruments: tuple[str, ...] = ()
    start: date | datetime | str | None = None
    end: date | datetime | str | None = None
    columns: tuple[str, ...] = ()
    filters: tuple[Filter, ...] = ()
    knowledge_time: datetime | str | None = None
    snapshot_id: str = "latest"
    adjustment: Literal["none", "qfq", "hfq"] = "none"
    order_by: tuple[str, ...] = ()
    limit: int | None = None
    # PIT datasets refuse to answer without a knowledge_time unless the caller
    # explicitly asks for every revision; see DataClient.query.
    all_revisions: bool = False

    def __post_init__(self) -> None:
        if not self.dataset or self.dataset.strip() != self.dataset:
            raise ValueError("dataset must be a non-empty canonical name")
        object.__setattr__(self, "instruments", tuple(self.instruments or ()))
        object.__setattr__(self, "columns", tuple(self.columns or ()))
        object.__setattr__(self, "filters", tuple(self.filters or ()))
        object.__setattr__(self, "order_by", tuple(self.order_by or ()))
        if self.adjustment not in {"none", "qfq", "hfq"}:
            raise ValueError(f"Unsupported adjustment: {self.adjustment}")
        if self.limit is not None and self.limit < 0:
            raise ValueError("limit must be >= 0")
        if self.start is not None and self.end is not None:
            start_dt = _query_bound(self.start)
            end_dt = _query_bound(self.end)
            is_after = start_dt >= end_dt + timedelta(days=1) if _date_only(self.end) else start_dt > end_dt
            if is_after:
                raise ValueError("start must not be after end")


@dataclass(frozen=True)
class Coverage:
    requested_start: str | None = None
    requested_end: str | None = None
    returned_rows: int = 0
    expected_rows: int | None = None
    missing_partitions: tuple[str, ...] = ()
    missing_instruments: tuple[str, ...] = ()
    missing_fields: tuple[str, ...] = ()
    expected_partitions: int | None = None
    present_partitions: int = 0
    # How the gap check was made: "calendar" and "boundary" are proofs,
    # "unverified" means the snapshot carried no calendar to check against.
    method: str = "unverified"

    @property
    def ratio(self) -> float | None:
        if self.expected_rows in (None, 0):
            return None
        return self.returned_rows / self.expected_rows


@dataclass(frozen=True)
class ProvenanceRef:
    snapshot_id: str
    dataset: str
    partition_versions: tuple[str, ...] = ()
    source_ids: tuple[str, ...] = ()
    algorithm_version: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DataWarning:
    code: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DataError:
    code: str
    message: str
    retryable: bool = False
    details: dict[str, Any] = field(default_factory=dict)


class QDataError(Exception):
    """Base class for typed programming/query errors."""


class UnknownDatasetError(QDataError):
    pass


class UnknownFieldError(QDataError):
    pass


class AmbiguousInstrumentError(QDataError):
    pass


class InvalidQueryError(QDataError):
    pass


class IncompleteDataError(QDataError):
    pass


class DataFailureError(QDataError):
    pass


class SnapshotNotFoundError(QDataError):
    pass


T = TypeVar("T")


@dataclass(frozen=True)
class DataResult(Generic[T]):
    data: T
    status: ResultStatus
    coverage: Coverage
    snapshot_id: str
    contract_version: str
    provenance: ProvenanceRef
    warnings: tuple[DataWarning, ...] = ()
    errors: tuple[DataError, ...] = ()
    request_id: str = field(default_factory=lambda: uuid4().hex)

    def to_pandas(self):
        import pandas as pd

        if isinstance(self.data, pd.DataFrame):
            return self.data.copy()
        if hasattr(self.data, "to_pandas"):
            return self.data.to_pandas()
        return pd.DataFrame(self.data)

    def to_arrow(self):
        import pyarrow as pa

        return pa.Table.from_pandas(self.to_pandas(), preserve_index=False)

    def to_polars(self):
        try:
            import polars as pl
        except ImportError as exc:
            raise ImportError("to_polars() requires the optional 'polars' package") from exc
        return pl.from_pandas(self.to_pandas())

    def require_complete(self) -> DataResult[T]:
        if self.status is not ResultStatus.COMPLETE:
            raise IncompleteDataError(f"Dataset result is {self.status.value}; expected COMPLETE")
        return self

    def raise_for_failure(self) -> DataResult[T]:
        if self.status in {ResultStatus.FAILED, ResultStatus.UNSUPPORTED}:
            detail = "; ".join(error.message for error in self.errors) or self.status.value
            raise DataFailureError(detail)
        return self


def _date_only(value: object) -> bool:
    if isinstance(value, date):
        return not isinstance(value, datetime)
    if isinstance(value, str):
        text = value.strip()
        return (len(text) == 8 and text.isdigit()) or (
            len(text) == 10 and text[4] == text[7] == "-"
        )
    return _is_int_yyyymmdd(value)


def _query_bound(value: date | datetime | str) -> datetime:
    dt = _as_datetime(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=SHANGHAI_TZ)
    return dt.astimezone(timezone.utc)


def _as_datetime(value: date | datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time())
    text = str(value).strip()
    if len(text) == 8 and text.isdigit():
        return datetime(int(text[:4]), int(text[4:6]), int(text[6:8]))
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text)


__all__ = [
    "AmbiguousInstrumentError",
    "Coverage",
    "DataError",
    "DataFailureError",
    "DataQuery",
    "DataResult",
    "DataWarning",
    "Filter",
    "IncompleteDataError",
    "InvalidQueryError",
    "ProvenanceRef",
    "QDataError",
    "ResultStatus",
    "SnapshotNotFoundError",
    "UnknownDatasetError",
    "UnknownFieldError",
]
