"""Data quality validation utilities.

Submodules:
    sources     — Source registry and parallel data fetcher
    comparator  — Cross-source comparison logic and configs
    consistency — Historical consistency checks
    trust       — Source reliability and trust matrix
    report      — Markdown report writers
    symbols     — Symbol utilities
    scoring     — Five-dimension quality scoring
    spot_check  — Random spot check functions
    scan        — DuckDB null-rate scanning
    compare     — Multi-source cross comparison CLI
    validation  — Scheduled validation (daily/weekly/trust-matrix)
    verify      — Cache coverage analysis + API cross validation
    coverage    — Per-table column coverage checking
    inventory   — Cache inventory & health (table-level catalog, storage audit)
    availability      — Unified source availability probing
    freshness         — Unified per-layer freshness & staleness scoring
    comparison_runner — Single fetch -> compare -> summary pipeline
    contract_guard    — Fail-Fast 4-layer qdata contract enforcement
"""

from __future__ import annotations

from ._new_stack_shim import build_new_stack_sources
from .availability import SourceStatus, check_sources
from .comparator import (
    ALL_CONFIGS,
    ComparisonConfig,
    ComparisonSummary,
    Discrepancy,
    FieldRule,
    compare_sources,
)
from .compare import compare_sources_cli, print_summary, run_compare
from .comparison_runner import run_comparison
from .consistency import (
    ANCHOR_DATES,
    check_historical_consistency,
    check_timeseries_correlation,
)
from ._layout import discover_lake_tables, extract_date_range, extract_latest_date
from .contract_guard import ContractViolationError, assert_table_contract
from .value_rules import check_frame_value_sanity, check_parquet_physical_health, check_primary_key_duplicates
from .coverage import ALL_TABLES, TABLES, TABLES_EXTRA, check_table
from .coverage import report as coverage_report
from .freshness import FreshnessInfo, get_freshness, is_stale, score_for_days_since, status_for_days_since
from .inventory import build_inventory, run_inventory, to_markdown
from .report import write_report_to_md, write_spot_check_report
from .scan import print_report, scan_table
from .scoring_core import generate_quality_report
from .scoring_rules import (
    score_accuracy,
    score_availability,
    score_completeness,
    score_consistency,
    score_freshness,
)
from .source_registry import SourceMeta, SourceRegistry, registry
from .sources import FetchResult, available_sources, create_source, fetch_from_sources
from .spot_check import (
    run_spot_check,
    spot_check_daily,
    spot_check_extreme_symbols,
    spot_check_finance,
    spot_check_index_coverage,
    spot_check_timeseries_completeness,
    spot_check_valuation,
)
from .symbols import get_all_stock_symbols, get_index_constituents, get_random_symbols
from .trust import (
    TRUST_DATA_TYPES,
    TRUST_GRADE_MAP,
    check_source_warnings,
    format_trust_matrix,
    generate_trust_matrix,
    get_source_reliability,
    grade_from_score,
)
from .validation import run_validation
from .verify import (
    ALL_FIELDS,
    TABLE_DIRS,
    TABLE_LABELS,
    CacheSource,
    cross_validate_api,
    run_verify_data_quality,
)

__all__ = [
    "ALL_CONFIGS",
    "ALL_FIELDS",
    "ALL_TABLES",
    "ANCHOR_DATES",
    "TABLES",
    "TABLES_EXTRA",
    "TABLE_DIRS",
    "TABLE_LABELS",
    "TRUST_DATA_TYPES",
    "TRUST_GRADE_MAP",
    "CacheSource",
    "ComparisonConfig",
    "ComparisonSummary",
    "ContractViolationError",
    "Discrepancy",
    "FetchResult",
    "FieldRule",
    "FreshnessInfo",
    "SourceMeta",
    "SourceRegistry",
    "SourceStatus",
    "assert_table_contract",
    "check_frame_value_sanity",
    "check_parquet_physical_health",
    "check_primary_key_duplicates",
    "discover_lake_tables",
    "extract_date_range",
    "extract_latest_date",
    "available_sources",
    "build_inventory",
    "build_new_stack_sources",
    "check_historical_consistency",
    "check_source_warnings",
    "check_sources",
    "check_table",
    "check_timeseries_correlation",
    "compare_sources",
    "compare_sources_cli",
    "coverage_report",
    "create_source",
    "cross_validate_api",
    "fetch_from_sources",
    "format_trust_matrix",
    "generate_quality_report",
    "generate_trust_matrix",
    "get_all_stock_symbols",
    "get_freshness",
    "get_index_constituents",
    "get_random_symbols",
    "get_source_reliability",
    "grade_from_score",
    "is_stale",
    "print_report",
    "print_summary",
    "registry",
    "run_compare",
    "run_comparison",
    "run_inventory",
    "run_spot_check",
    "run_validation",
    "run_verify_data_quality",
    "scan_table",
    "score_accuracy",
    "score_availability",
    "score_completeness",
    "score_consistency",
    "score_for_days_since",
    "score_freshness",
    "spot_check_daily",
    "spot_check_extreme_symbols",
    "spot_check_finance",
    "spot_check_index_coverage",
    "spot_check_timeseries_completeness",
    "spot_check_valuation",
    "status_for_days_since",
    "to_markdown",
    "write_report_to_md",
    "write_spot_check_report",
]
