> **v2.0.0 已完成全量收敛（2026-12-25）**：旧版迁移代码（`core/`、`data/`、`data_download/`、`data_quality/`、`schemas/` 等 ~49.3k 行）已归档至 tag `archive/v1-legacy-monolith` 并从 `main` 移除；`src/qdata/` 已收敛为 55 个文件 / ~9.1k 行统一内核。已落地相对路径化（B1）、粗粒度年/月/日分区与日历级覆盖校验（B2）、Manifest-First 零 DuckDB 只读降级与原子 `snapshots/CURRENT`（B3）、原生 `TushareProvider`（B4）、纯 v2 `scripts/routine_update.py` + 向后兼容 `export-legacy`，以及全仓无豁免 `ruff` + `mypy` CI。以下保留 2026-09-14 v1 通电历史记录。

# v1 内核状态（2026-09-14）

本文记录 v1 内核通电这一轮做了什么、验证证据是什么、以及还差什么。
上游设计以 [standalone_quant_data_platform_final_design_20260911.md](standalone_quant_data_platform_final_design_20260911.md)
的 U1–U15 编号为准。

## 1. 这一轮解决的问题

上一版 `8e87fc2` 建立了 v1 内核的骨架，但骨架没有通电，并且有三处会静默出错的缺陷。

### 1.1 写链路没有任何使用者

`raw_gate` / `contract_gate` / `dataset_gate` / `publish_gate` / `merge_sources` /
`QualityLedger` / `InstrumentMaster` / `IngestionPlan` / `record_run` / `as_of` 全部
零调用点。唯一的写入方 `migration/legacy.py` 绕过了所有质量门和多源合并。

现在有了 `qdata.ingestion.IngestionService`，它是唯一的写入口：

```text
plan -> provider fetch -> raw artifact -> raw gate -> normalize
     -> deterministic merge -> contract gate -> dataset gate
     -> materialize -> publish gate -> atomic snapshot commit
```

每一步写台账。`tests/ingestion/test_ingestion_service.py::test_run_publishes_and_records_every_ledger`
断言 `ingestion_runs`、`ingestion_tasks`、`source_attempts`、`quality_results`、
`raw_artifacts`、`retention_refs` 六张表在一次普通运行后都非空。

### 1.2 `write_version` 的崩溃窗口会永久毒化分区

旧实现是 `mkdir` → `os.replace(data)` → 写 provenance。在 mkdir 之后崩溃会留下一个
存在但为空的版本目录；重试命中 `if not final.exists()` 判断直接跳过，目录永远修不回来，
而读取端返回 0 行、状态 `COMPLETE`、零告警。

现在整个版本目录在 staging 里组装完成（`data.parquet` + `provenance.json` +
`_COMMITTED` 标记，标记最后写），再用一次 `os.replace` 整目录发布。没有 `_COMMITTED`
的目录不算已发布版本，重试会重建它。`Materializer` 在登记进 catalog 之前调用
`store.verify()`，所以 catalog 不可能指向一个没有载荷的分区。

锁定测试：`tests/storage/test_fault_injection.py`（10 个用例）。

### 1.3 Coverage 是空壳

旧实现只填 `returned_rows`。查 `2025-01-02..2025-01-10` 而只有 2 天数据时返回
`COMPLETE`，`expected_rows=None`，`missing_partitions=()`。

现在 `CoverageResolver` 按快照内的 `trading_calendar` 核对期望分区：

- 有日历 → 精确到缺哪几个交易日，状态降为 `PARTIAL`；周末不算缺口；
- 请求区间超出日历自身覆盖范围 → 标记 `>YYYY-MM-DD (outside calendar)`，不谎称完整；
- 无日历 → 只能证明边界缺口，方法记为 `boundary` 或 `unverified`，并发
  `COVERAGE_UNVERIFIED` 告警；
- 请求的标的一行没返回 → 进 `missing_instruments`，状态 `PARTIAL`；
- 请求的字段全空 → 进 `missing_fields`。

`ResultStatus.EMPTY` 现在只在"确实没有东西可缺"时出现，与 `MISSING`（数据集没发布）
和 `PARTIAL`（有已知缺口）分开。

锁定测试：`tests/api/test_coverage.py`（10 个用例）。

### 1.4 PIT 不去重、`required` 不强制

旧实现只做 `available_at <= knowledge_time` 过滤，不按业务键取最新修订：一份被追溯
修正的年报会返回两行。而且 `pit_policy="required"` 没有任何强制力。

修复过程中暴露出一个更深的建模问题：`financial_income` 的主键是
`(symbol, report_date, report_type)`，**物理上装不下同一份报告的两个版本**。
所以契约现在区分两个键：

- `business_key` = 声明的主键，一次观测的身份；
- `storage_key` = PIT 数据集再加上披露时间列，磁盘上的唯一键。

采集按 `storage_key` 落盘，`as_of` 按 `business_key` 取最新修订。缺披露列的 PIT
数据集在采集阶段就会被拒绝发布。

锁定测试：`tests/api/test_pit.py`（10 个用例）。

## 2. 一并解决的其他问题

| 问题 | 处理 |
|---|---|
| 无分区裁剪，查一天要读全量 | 日期分区在 catalog 层按范围裁剪，列下推到 Parquet |
| 契约没有单位/描述 | `contracts/overlay.py` 人工标注核心数据集；`test_curated_datasets_are_fully_documented` 保证不退化 |
| 已注册分区文件丢失时静默少行 | `read_paths` 返回缺失清单 → `PARTITION_UNREADABLE` 告警 + `PARTIAL` |
| qfq 锚点跟随查询窗口 | 锚点改为由快照内整个因子数据集决定，换查询窗口不改变某一天的复权价 |
| 多源合并 `iterrows` 逐行 | 改为 melt/向量化；冲突有数值容差；field_state 记录每个 cell 的来源 |
| 重复主键被静默 drop | `merge_sources` 统计并上报，contract gate 据此失败 |
| `InstrumentMaster` 用 `catalog._connect` | 改用公开 `connect()`；`attach()` 只读、不建表；找不到抛 `KeyError`、歧义抛 `AmbiguousInstrumentError` |
| CLI 只有 downloader | 9 个子命令 + 结构化退出码；`--help` 不再加载重型 registry |
| 每写一行台账都重开 DuckDB | `Catalog.batch()` 按任务持有一次连接；实测 10 个集成用例 60s → 16s |
| 干净环境 2 failed + 1 error | `unavailable_adapters()` 把"缺可选 SDK"变成显式状态，测试据此断言而非静默变短 |
| 无 CI | `.github/workflows/ci.yml`：核心依赖矩阵（3.10/3.11/3.12）+ provider SDK 作业 + ruff/mypy |
| `requests`/`urllib3` 未声明 | 干净 venv 里 `pip install -e .` 后 import 就失败；已补进依赖，并加 `tests/test_packaging.py` 锁住"模块级 import 必须在 pyproject 里声明" |

DuckDB 的写句柄会独占文件锁，**同进程和跨进程的读都会被挡住**（已实测）。因此
catalog 的写句柄按任务而不是按对象生命周期持有：读者被挡住的时间是一个任务，
不是一整轮运行。

## 3. 验证证据

```text
干净 venv（只装核心依赖）：171 passed, 2 skipped
  之前：79 passed, 2 failed, 1 error
  跳过的 2 个显式说明"需要可选 provider SDK"

ruff  (v1 内核 11 个包)：All checks passed
mypy  (api/catalog/contracts/storage/transforms/providers/quality)：no issues found in 29 source files
```

生产规模端到端（66 个交易日 × 5,500 标的 = 363,000 行，与真实 staging 导入同量级）：

```text
migrate   10.3s   66 个分区，363,000 行，quarantined=0
verify     2.2s   matched=True，only_in_legacy=0，only_in_qdata=0，field_mismatches={}
query
  1 天 1 标的      98ms   COMPLETE  1 行        parts 1/1
  1 个月全市场    181ms   COMPLETE  115,500 行  parts 21/21
  全区间          416ms   COMPLETE  363,000 行  parts 66/66
  区间超出日历    450ms   PARTIAL   363,000 行  missing=['>2026-09-10 (outside calendar)']
磁盘  legacy 16MB -> qdata 21MB（多出的是 provenance 与 field_state sidecar）
```

分区裁剪有效：单日单标的查询 98ms，而不是全量 416ms。

## 4. 还差什么

按优先级：

1. **真实数据尚未迁入。** 上面的数字来自合成数据集；真正的
   `data_cache/market_data` 不在本仓库，需要在本机执行 `qdata migrate` + `qdata verify`
   并把差异报告存档。这是切 Reader 的前置条件，工具已经就绪。
2. **消费方仍然是 0。** `quant-core`、`investment-platform`、`etf-strategy-admission`、
   `short-alpha-admission` 四个仓库都还没有依赖 `quant-data-platform`。建议先切
   `etf-strategy-admission`——它自建的 `data/` 里已经有 `contracts.py`、`catalog.py`，
   语义最接近，改造成本最低。
3. **真实 Provider 插件。** 目前只有 `LegacyRouterProvider`（转发到迁移过来的旧
   router）和 `FrameProvider`（内存/fixture）。Tushare、AKShare 的独立插件还没写，
   限流预算、分页断点、重试退避也还没实现。
4. **契约标注只覆盖 5 个核心数据集。** 其余 102 个仍是机械投影，没有单位和描述。
   `schemas/TABLES` 仍是事实源，`DatasetContract` 是其派生视图——U6 还没真正达成。
5. **`upstream="unknown"`。** 除 9 条精选 binding 外，其余 source_id 仍是
   `legacy.router.*` 占位，AKShare 背后的真实上游没有逐个拆开（U5 只做了一半）。
6. **边界未收敛。** `data/news` 的 3,498 行 NLP、`core/config.py` 里的研究层配置
   （`FACTOR_CACHE_DIR`、`TEMP_BACKTEST_DIR`、`CHAMPIONS_REGISTRY_PATH` 等）、
   4 份并存的 normalize 实现都还在。
7. **未实现：** Arrow 数据面与 HTTP 服务（U13/U14）、对象存储后端（U15）、
   跨进程并发 Writer。当前是单机单 Writer 模型，暂时够用。

设计文档第 22 节的七项交付，现在是 5/7（缺"真实双跑差异报告"和"analysis_v2 只读兼容门面"）。
