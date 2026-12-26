# AGENTS.md — quant-data-platform (qdata v2.0.0)

## Architecture

`quant-data-platform` (`qdata` v2.0.0) is the unified, portable, PIT-safe single source of truth for market data acquisition, normalization, canonical snapshot storage, and quality contracts (`QDATA_ROOT`).

- **Zero legacy monolith**: the pre-v2 migrated packages (`core/`, `data/`, `data_download/`, `data_quality/`, `schemas/`) were archived to tag `archive/v1-legacy-monolith` and removed.
- **Portable Manifest-First Canonical Store**:
  - `canonical/dataset=<d>/partition=<YYYY|YYYY-MM|YYYY-MM-DD|all>/version=v_<hash>/{data.parquet, provenance.json, _COMMITTED}`
  - `snapshots/<snapshot_id>.json` (relative POSIX paths, immutable source of truth)
  - `snapshots/CURRENT` (atomic plain-text pointer updated LAST on publish)
  - `catalog/qdata.duckdb` (local rebuildable index; read-only clients fall back seamlessly to `snapshots/` when absent or incompatible)
- **Single write path**: `qdata.ingestion.IngestionService` + native `qdata.providers` (`TushareProvider`, `EastMoneyF10Provider`, `TencentQuoteProvider`, `SinaF10Provider`).
- **Backward-compatible projection**: `qdata export-legacy` projects snapshots into coarse `market_data/{layer}/{dataset}/{YYYY}.parquet` during downstream migration.

## Hard Boundaries

- **Zero provider SDK leakage on the read path**: `qdata.open_client()` / `DataClient.query()` never import provider SDKs (`akshare`, `tushare`, `baostock`, `jqdatasdk`, `efinance`), never open sockets, and never write to disk.
- **Declarative contracts**: `src/qdata/contracts/builtin_tables.json` + curated `src/qdata/contracts/overlay.py` are the single source of truth for all 115 datasets.
- **No research/strategy logic**: never add factor definitions, backtesting, admission gates, or portfolio optimization here.
- **Full-repo lint and typing**: zero exclusions.

## Required Checks Before Push

```bash
ruff check src tests scripts
mypy --ignore-missing-imports --no-strict-optional src/qdata
pytest -q
```
