# Quant Data Platform

`quant-data-platform` is the standalone home for the data subsystem currently embedded in
`analysis_v2`. The first release is intentionally compatibility-oriented: it migrates the
existing schemas, adapters, router, local Parquet/DuckDB store, download plans, and quality
checks before changing their public behavior.

## Migration status

This repository is the first extraction baseline. The package layout mirrors the current
`analysis_v2` data packages so that imports and behavior can be compared mechanically.

The following upgrades are deliberately deferred until the equivalent migration is verified:

- Dataset/Query as the new primary read API;
- immutable Raw Artifacts and Snapshot Catalog;
- field-level provenance and deterministic multi-source merge;
- PIT-aware temporal queries;
- Arrow/HTTP service interfaces.

See [`docs/design/migration_first_extraction_design_20260911.md`](docs/design/migration_first_extraction_design_20260911.md)
for the migration plan and [`docs/design/standalone_quant_data_platform_final_design_20260911.md`](docs/design/standalone_quant_data_platform_final_design_20260911.md)
for the post-migration upgrade path.
The concrete implementation checklist and test evidence are recorded in
[`docs/design/migration_status_20260911.md`](docs/design/migration_status_20260911.md).

## Local development

```bash
pip install -e '.[dev]'
python -c 'import qdata; import qdata.data; print(qdata.__version__)'
pytest
```

Provider SDKs are optional. Install only the sources required by the current run, for example:

```bash
pip install -e '.[akshare,tushare]'
```

The migration baseline can read the existing cache root by setting the same `ANALYSIS_*`
environment variables used by `analysis_v2`, or by passing an explicit settings object once the
compatibility wrapper is initialized.

## 批量导入与验收

当本机已有 Tushare 日刷新 staging 缓存时，可把最近区间导入 qdata 的标准分区：

```bash
PYTHONPATH=src python -m qdata.data_download.staging_import \
  --start 2026-06-11 --end 2026-09-11
PYTHONPATH=src python -m qdata.data_quality.recent_range \
  --start 2026-06-11 --end 2026-09-11
```

导入器会统一股票代码、日期、行情/估值字段，并通过 `StoreManager` 的 schema、质量门禁
和原子 upsert 落盘；验收器会报告交易日覆盖、分区完整性、主键唯一性和关键字段非空率。
缺失的最新交易日会保留为显式缺口，不会用少量测试行伪装成全市场数据。
