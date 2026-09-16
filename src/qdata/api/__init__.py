"""Stable public read API."""

from .client import DataClient, open_client
from .coverage import CoverageResolver, PartitionCoverage
from .models import (
    AmbiguousInstrumentError,
    Coverage,
    DataError,
    DataFailureError,
    DataQuery,
    DataResult,
    DataWarning,
    Filter,
    FilterOperator,
    IncompleteDataError,
    InvalidQueryError,
    ProvenanceRef,
    QDataError,
    ResultStatus,
    SnapshotNotFoundError,
    UnknownDatasetError,
    UnknownFieldError,
)

__all__ = [
    "AmbiguousInstrumentError", "Coverage", "CoverageResolver", "DataClient", "DataError",
    "DataFailureError", "DataQuery", "DataResult", "DataWarning", "Filter", "FilterOperator",
    "IncompleteDataError", "InvalidQueryError", "PartitionCoverage", "ProvenanceRef",
    "QDataError", "ResultStatus", "SnapshotNotFoundError", "UnknownDatasetError",
    "UnknownFieldError", "open_client",
]
