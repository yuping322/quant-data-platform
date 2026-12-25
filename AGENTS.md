# AGENTS.md — quant-data-platform (qdata)

## Maintenance / Bug-Only Freeze

`quant-data-platform` (`qdata`) is **feature-frozen (Bug-only maintenance mode)** as the single source of truth for market data acquisition, normalization, PIT/snapshot storage, and quality contracts (`QDATA_ROOT` / `QDATA_MARKET_DATA_DIR`).

## Hard Boundaries

- **Zero provider SDK leakage in core read path**: `api`, `catalog`, `contracts`, `storage`, `transforms`, `quality` must work with core dependencies only (no `akshare`, `tushare`, `baostock`, `jqdatasdk`, or `efinance` imports on the read path).
- **No research/strategy logic**: never add factor definitions, backtesting, admission gates, or portfolio optimization here.
- **No reverse sibling imports**: do not introduce new imports from `analysis_v2`, `qsearch`, `factor_compute`, `factor_evaluation`, `strategy_builder`, `strategy_evaluation`, `factor_portfolio_engine`, or `short_alpha_admission`.
- **Allowed changes**: bug fixes, data-quality/PIT/schema hardening, adapter stability fixes, and compatibility fixes only.

## Required Checks Before Push

```bash
ruff check src/qdata/api src/qdata/catalog src/qdata/contracts src/qdata/ingestion src/qdata/providers src/qdata/quality src/qdata/reference src/qdata/storage src/qdata/transforms src/qdata/migration src/qdata/cli
mypy --ignore-missing-imports --no-strict-optional --follow-imports=silent src/qdata/api src/qdata/catalog src/qdata/contracts src/qdata/storage src/qdata/transforms src/qdata/providers src/qdata/quality
pytest -q
```
