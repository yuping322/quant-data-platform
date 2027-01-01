# Quant Data Platform

`quant-data-platform` (Python package `qdata` v2.0.0) is the standalone, portable,
PIT-safe data base layer for quantitative research: contract-driven, read/write
separated, reproducible by snapshot, and explicit about what is missing.

## 当前状态（v2.0.0）

仓库已完成全量收敛：旧版迁移单体（`core/`、`data/`、`data_download/`、`data_quality/`、
`schemas/` 等 ~49.3k 行）已归档至 git tag `archive/v1-legacy-monolith` 并从 `main` 移除。
当前 `src/qdata/` 为 55 个文件 / ~9.1k 行统一内核，全仓实施无豁免 `ruff` + `mypy` 检查。

```text
Provider.fetch -> RawArtifact(+manifest) -> raw gate -> binding normalize
  -> deterministic merge -> contract gate -> dataset gate
  -> Materializer(原子发布, 相对路径) -> publish gate -> Manifest-First Snapshot
                                                                    |
                                                DataClient.query ---+  (零 SDK / 只读 / 零 DuckDB 可降级)
```

已实现并有测试锁定：

| 能力 | 说明 |
|---|---|
| `DataQuery` / `DataResult` | 6 种状态 + Coverage + provenance，不再用裸 DataFrame 表达一切 |
| Portable Snapshot Store | 内容寻址版本、相对 POSIX 路径、原子目录发布、`snapshots/<sid>.json` + `snapshots/CURRENT` 原子指针 |
| Manifest-First 只读 | 缺失或损坏 `catalog/qdata.duckdb` 时无缝降级至纯 JSON 清单只读（零写盘、零锁） |
| 粗粒度时间分区 | 支持 `YYYY` / `YYYY-MM` / `YYYY-MM-DD` 裁剪、增量 merge-upsert 与 `allow_growth` 发布门 |
| Coverage | 按交易日历核对日分区与粗分区内部实际交易日；核不了就说核不了，不谎称 COMPLETE |
| PIT | `knowledge_time` 按业务键取最新修订；PIT 数据集缺 `knowledge_time` 直接报错 |
| 声明式契约 | `src/qdata/contracts/builtin_tables.json`（115 张表）+ `overlay.py` 语义/单位/币种标注 |
| 多源治理 | 原生 `TushareProvider` + 免费源（EastMoney / Tencent / Sina / Macro / FRED / AkShare staging），角色 + 优先级合并 |
| 质量门 | raw / contract / dataset / publish 四层，全部写入 `quality_results` |
| 持久台账 | `ingestion_runs` / `ingestion_tasks` / `source_attempts` / `conflicts` / `retention_refs` |
| 复权 | 未复权 OHLCV + 独立或 ETF 行内 `adj_factor` + 查询期变换，锚点由快照决定（`qfq` 超出 `end` 自动告警） |
| Instrument master | `uuid5` 确定性 ID、provider alias、歧义报错 |
| 向后兼容投影 & Bundle | `qdata export-legacy` 增量导出粗分片 `market_data/`；`qdata export-etf-bundle` 导出标准化 ETF/宏观/正交 PIT bundle |
| 运维 CLI | `datasets / describe / query / snapshots / status / ingest / migrate / export-legacy / export-etf-bundle / catalog-rebuild / verify / gc` |

## 快速开始

```bash
pip install -e '.[dev]'
python -m pytest -q
```

读取（不联网、不写盘，无需 `catalog/qdata.duckdb`）：

```python
from qdata import DataQuery, open_client

client = open_client("./data")
result = client.query(
    DataQuery(
        dataset="stock_daily",
        instruments=("600000",),
        start="2026-06-11",
        end="2026-09-10",
        columns=("symbol", "date", "close"),
        adjustment="qfq",
    )
)
result.require_complete()          # 有缺口就抛错，而不是悄悄少几行
df = result.to_pandas()
print(result.coverage.missing_partitions, result.provenance.source_ids)
```

固定快照，运行期间不随新数据漂移：

```python
snapshot = client.snapshot("snap_20260911_...")
prices = snapshot.market.daily(start="2026-01-01", end="2026-06-30")
```

Point-in-time：

```python
income = client.query(
    DataQuery("financial_income", knowledge_time="2026-06-30T18:00:00+08:00")
)
```

`financial_income` 这类会被追溯修正的数据集，不传 `knowledge_time` 会直接报错；
确实想读全部修订时传 `all_revisions=True`，把选择写在代码里。

## 采集与例行更新

```bash
qdata --root ./data ingest stock_daily adj_factor --start 2026-09-01 --end 2026-09-11 --granularity year --dry-run
qdata --root ./data ingest stock_daily adj_factor --start 2026-09-01 --end 2026-09-11 --granularity year
qdata --root ./data status stock_daily
qdata --root ./data catalog-rebuild   # 从 snapshots/ 重建本地 DuckDB 索引
```

原生采集可用 `--source tushare`、`free` 或 `all` 选择数据源。需要 AkShare 的来源可安装
`pip install -e '.[akshare]'`。按标的采集请指定一张表和带交易所后缀的代码。财报按报告期末分区，
FullA 增量任务仍按公告日扫描。外汇表中 `usd_cny` 为在岸汇率，`usd_cnh` 为 FXCM 离岸报价。

FullA 的衍生表和历史表可通过 `--source snapshot` 从另一份本地快照回放。它读取源目录的
`CURRENT`，校验每个分区的校验和，再经过原生入库质量检查。它会读取所选表的所有分区，
不接受日期或标的过滤。回放和按标的采集请使用新的目标目录，或加 `--no-publish` 保持当前快照不变。

```bash
qdata --root ./etf-sample ingest etf_hist --source free --symbols 510300.SH --start 2026-12-29 --end 2026-12-29
qdata --root ./replay ingest goodwill stock_weekly --source snapshot --from-root ./fulla
```

### 跨项目准备与按表验收

[数据验收报告与后续任务](docs/reports/README.md) 按日期保留生产快照、回补前后差异、逐项目和逐策略的检查结果。

[跨项目需求清单和补齐顺序](docs/consumer-demand.md) 汇总 14 个项目、70 张表的字段和历史范围。
用 `python -m scripts.fulla_demand --datasets daily_basic,money_flow` 查影响范围，
加 `--root "$QDATA_ROOT" --inventory` 核对已发布快照。新增补充源可[按表试采](docs/fulla-trial.md)，
一次验证多个表及其依赖。历史补采和线上发布分开执行。

### GitHub FullA 例行

生产入口 [routine-data-update.yml](.github/workflows/routine-data-update.yml) 从固定标签
`routine-lake-v2-r7` 检出并核对提交 SHA，在临时目录执行 `python -m scripts.fulla_cycle`。自然调度在发布和来源检查均通过后，再核对正式指针并将验证记录写入私有库 `routine-evidence/<发布标签>/`，上传后逐字节读回。按同一提交统计五个连续新增行情的交易日、周更和月更。手动回放、重复日期及跳过运行不增加日更天数。
更新生产版本前，先在主分支运行只读回放和补充源试采，再新增标签、同步修改工作流的标签和 SHA。
日、周、月联合验收使用 `mode=all`、`verify_main=true` 和 `dry_run=true`。该任务与生产写入共用队列，保证三种模式核对同一份 `CURRENT`，全程不发布。单模式只读试采仍可并行。
[采集范围与恢复规则](docs/fulla-coverage.md) 列出备用来源、样本限制、校验和补跑条件。

- 工作日北京时间 19:17 更新 15 张主行情、4 张财务表和 54 张补充表（包括两张概念依赖表），次日 04:37 复核主任务。
  周六 10:17 检查全部 115 张登记表，19:37 为备用时段。每月首个周六扩大回查范围。
  GitHub 可能推迟调度。主任务缺席或失败时，备用任务再执行一次。
- 日、周、月分别回查 5、10、22 个交易日。两融按前一个交易日检查，互联互通缺报保留原日期。
  财报按公告日分别回查 3、16、38 天。冲突行不覆盖历史，财报待复核样本单独保存。
- 发布前核对快照、历史文件和行数，发布后读回 `snapshots/CURRENT`。
  若个别补充表失败、超时、部分缺失或超过时效阈值，本轮已校验的行情仍可发布，
  任务最后明确报错，以便备用时段补跑。报告中 `health.review` 包括空响应和冲突等需要关注的异常。
- 手动运行保持 `candidate` 为空。`dry_run=true` 仅在临时目录验收。
  首次迁移使用 `prepare-fulla-v2.yml`，只有不存在活动指针时才可指定候选快照。
  `fulla-status.yml` 核对线上快照，`verify-fulla-feeds.yml` 回放主行情，`fulla-trial.yml` 验收补充源。
  只查上游是否已出数，可给 `verify-fulla-feeds.yml` 传 `probe_session=YYYY-MM-DD`，无需下载数据湖。
  指数日线仅探测沪深 300，两融查前一交易日，互联互通缺报单列。正式发布仍需全量验证。
  通用本地入口 `scripts/routine_update.py` 不负责 FullA 的云端更新。

写命令退出码可被调度器区分：`0` 完成，`2` 部分完成，`3` 失败，`4` 用法错误。

## 从旧 Parquet 目录迁移与向后兼容导出

```bash
qdata --root ./data migrate /path/to/market_data --granularity year --dry-run
qdata --root ./data migrate /path/to/market_data --granularity year --incremental
qdata --root ./data verify --legacy /path/to/market_data --datasets stock_daily
qdata --root ./data export-legacy --out /path/to/market_data
```

`verify` 输出逐字段差异报告（主键、dtype、数值容差、单边多余行）。迁移进来的数据字段
状态一律标 `UNKNOWN_LEGACY`——旧数据没有 provenance，不伪造。

## Provider

可选 SDK 按需安装：

```bash
pip install -e '.[tushare]'
```

读路径永远不会 import 它们，`tests/api/test_read_path_isolation.py` 用子进程和
socket 拦截锁住了这一点。

## 历史归档

旧版迁移单体（`core/`、`data/`、`data_download/`、`data_quality/`、`schemas/`）已完整
归档于 git tag `archive/v1-legacy-monolith`。仅读已退役的 `analysis_v2` 仓库可将依赖
固定在 `quant-data-platform<2.0`；其余活跃下游消费方请统一使用 `qdata.open_client()`
（过渡期可消费 `qdata export-legacy` 产出的 `market_data/` 粗分片视图）。

设计文档见 [`docs/design/`](docs/design/)，演进记录见
[`docs/design/v1_kernel_status.md`](docs/design/v1_kernel_status.md)。
