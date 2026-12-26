# AGENTS.md — quant-data-platform (qdata)

## Core Engine Freeze + Controlled Additive Data Expansion

`quant-data-platform` (`qdata`) is the single source of truth for market data acquisition, normalization, PIT/snapshot storage, and quality contracts (`QDATA_ROOT` / `QDATA_MARKET_DATA_DIR`).

- **Core engine frozen (Bug-only)**: `api/`, `catalog/`, `storage/`, `transforms/`, `ingestion/`, and `quality/` core read/snapshot/PIT semantics — plus the read-path zero-provider-SDK invariant — only accept bug fixes, stability/PIT/performance hardening, and backward-compatible fixes.
- **Controlled additive data expansion (allowed ongoing additions)**:
  - New data sources / provider adapters under `src/qdata/providers/`
  - New datasets / tables under `src/qdata/contracts/` and `src/qdata/schemas/`
  - Backward-compatible additive columns/fields on existing tables (never breaking/renaming existing primary keys, required columns, or unit semantics)
  - Standardized PIT Bundle export capabilities (e.g., ETF, macro, and orthogonal PIT bundles)

## Hard Boundaries

- **Zero provider SDK leakage in core read path**: `api`, `catalog`, `contracts`, `storage`, `transforms`, `quality` must work with core dependencies only (no `akshare`, `tushare`, `baostock`, `jqdatasdk`, or `efinance` imports on the read path).
- **No research/strategy logic**: never add factor definitions, backtesting, admission gates, or portfolio optimization here.
- **No reverse sibling imports**: do not introduce new imports from `analysis_v2`, `qsearch`, `factor_compute`, `factor_evaluation`, `strategy_builder`, `strategy_evaluation`, `factor_portfolio_engine`, or `short_alpha_admission`.
- **Additive schema discipline**: existing primary keys, required columns, and unit semantics must remain backward-compatible; new fields are strictly additive.

## Required Checks Before Push

```bash
ruff check src/qdata/api src/qdata/catalog src/qdata/contracts src/qdata/ingestion src/qdata/providers src/qdata/quality src/qdata/reference src/qdata/storage src/qdata/transforms src/qdata/migration src/qdata/cli
mypy --ignore-missing-imports --no-strict-optional --follow-imports=silent src/qdata/api src/qdata/catalog src/qdata/contracts src/qdata/storage src/qdata/transforms src/qdata/providers src/qdata/quality
pytest -q
```
