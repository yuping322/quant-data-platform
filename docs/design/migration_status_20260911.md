# 迁移实施状态（2026-09-11）

## 已完成

- 创建独立项目 `quant-data-platform`，Python 包名为 `qdata`。
- 迁移 Schema、Store、数据源适配器、Router、下载链路和通用质量检查。
- 迁移解除数据侧依赖所需的 `core` 子集，并将源码命名空间从 `analysis_v2` 改为 `qdata`。
- 增加 `pyproject.toml`、可选 Provider extras、`qdata`/`python -m qdata` CLI 入口。
- 增加 `qdata.store`、`qdata.cache`、`qdata.types` 顶层库门面，底层实现暂保持原目录以降低迁移风险。
- `analysis_v2` 增加 opt-in 兼容桥：设置 `ANALYSIS_DATA_ENGINE=qdata` 后，`data`、`data_download`、`data_quality` 的公开入口转向 qdata；未设置时仍走旧实现。
- 将设计文档复制到本项目 `docs/design/`，使独立项目自包含。

## 验证结果

在 `analysis_v2/.venv` 中执行：

```bash
cd quant-data-platform
PYTHONPATH=src python -m pytest -q
# 77 passed

cd ../analysis_v2
pytest -o addopts='' -q tests/data/test_qdata_extraction_bridge.py
# 1 passed
```

独立项目测试覆盖 Schema 注册、适配器发现、Router 超时、存储读路径、Parquet、输出规范化和迁移边界检查。CLI `qdata --help` 与 `python -m qdata --help` 均可用。

## 有意保留的迁移边界

当前代码采用“先等价搬迁、后职责收敛”。`qdata/data` 中仍有少量策略池、概念映射和新闻 NLP 等边界模块副本，目的是先保证原 import 和测试可运行；它们不是最终的数据底座职责，后续健康评估完成后应移回 `analysis_v2` 研究层或改为调用 qdata。

旧 `qdata/data` Router、缓存和下载实现仍作为迁移期间的 Provider/Writer 兼容层保留；新的 v1 读路径已经切换到 Dataset/Query、不可变 Canonical 和 Snapshot。正式数据全量切换仍需按迁移工具生成 parity 报告后执行，HTTP 服务明确不属于本机 v1。

## 下一步（独立评估阶段）

1. 在干净环境验证仅安装 qdata 核心依赖时的本地 Schema/Store/StorageDataSource 能力。
2. 生成公共 API、Schema、ProviderBinding、同步计划和 CLI golden 快照。
3. 统计真实调用频率、数据质量失败、来源成功率和缓存热点。
4. 依次设计 U2–U6：读写分离、显式 `DataResult`、来源身份、多源策略和契约拆分。
5. 评估通过后再实施 Raw Artifact、Snapshot、PIT、instrument master 和独立复权。

## 最近三个月下载验收（2026-09-11）

已通过 `qdata.data_download.staging_import` 将本机 Tushare 日刷新缓存导入标准
Parquet 分区，范围为 `2026-06-11` 至 `2026-09-11`。交易日历共 66 个交易日，
当前源数据实际提供到 `2026-09-10`，因此 `stock_daily` 和 `stock_valuation` 均为
65 个完整分区、359,369 行；每日覆盖 5,507–5,550 个标的。

质量验收脚本检查了分区日期、日期列、主键空值、主键重复、负数行情值、字段非空率和
小规模测试分区。65 个已落盘交易日结构检查全部通过；`2026-09-11` 因上游尚未发布
完整批量数据而明确标记为缺失，而不是用 3 只测试股票填充。

结果文件：`data_cache/recent_staging_import_report.json`、
`data_cache/recent_range_quality_report.json`。当前数据可用于未复权日线 OHLCV 和
大部分估值筛选；估值表的 `pe_ttm` 约 71.88% 非空，早期日期的 `close`/`market_cap`
存在缺口，不能据此宣称所有估值字段全覆盖。复权价仍需独立、可审计的复权源后再启用。

验证命令：

```bash
PYTHONPATH=src python -m qdata.data_download.staging_import \
  --start 2026-06-11 --end 2026-09-11
PYTHONPATH=src python -m qdata.data_quality.recent_range \
  --start 2026-06-11 --end 2026-09-11
PYTHONPATH=src python -m pytest -q
PYTHONPATH=src python -m pytest -q src/qdata/data_download/tests/test_fetcher_date_normalization.py
```

当前结果为 `78 passed`，日期归一化专项为 `17 passed`。
## qdata v1 kernel implementation (2026-09-14)

本轮已将设计中的稳定内核落成代码，而不是继续停留在 Router 方案：

- `qdata.api` 提供冻结的 `DataQuery`、六态 `DataResult`、类型化异常及 Pandas/Arrow/Polars 转换。
- `qdata.contracts` 从现有 107 张表自动生成完整 `DatasetContract`，包含主键、分区、时间语义、PIT 和复权策略。
- `qdata.catalog` 使用 DuckDB + FileLock 管理 Contract、endpoint、Canonical 版本、Snapshot、运行和质量台账。
- `qdata.storage.CanonicalStore` 以 checksum 版本目录写 Parquet，禁止原地覆盖；`qdata.ingestion` 提供 Raw 脱敏 Manifest、Materializer、Plan/Task 状态。
- `qdata.reference` 提供 UUIDv5 Instrument Master/alias；`qdata.transforms` 提供 PIT 选择及 qfq/hfq 查询时复权。
- `qdata.providers` 提供 endpoint 级 Binding、authoritative/supplement/verification/emergency 策略和确定性字段合并；`qdata.migration` 提供旧 Parquet → v1 Snapshot 导入和 UNKNOWN_LEGACY 标记。
- `analysis_v2` 增加 `open_qdata_for_run`，正式任务解析并固定 Snapshot，写入 RunContext manifest 的 `data_snapshot_id`。

验证结果：qdata 本地测试 `82 passed`；analysis_v2 的 qdata extraction bridge `1 passed`。HTTP、对象存储、Arrow Flight 和多机 Writer 仍按冻结决策不在本机 v1 范围内。
