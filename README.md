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
| 复权 | 未复权 OHLCV + 独立 `adj_factor` + 查询期变换，锚点由快照决定（`qfq` 超出 `end` 自动告警） |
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

### GitHub FullA 例行

生产入口 [routine-data-update.yml](.github/workflows/routine-data-update.yml) 从固定标签
`routine-lake-v2-r1` 检出并核对提交 SHA，在临时目录执行 `python -m scripts.fulla_cycle`。
主分支可独立演进。更新生产版本时应新增标签、同步修改工作流的标签和 SHA，再验收云端读写。

- 工作日北京时间 19:17 更新 15 张日频表，次日 04:37 检查主任务是否成功。
  周六 10:17 检查最近五个交易日并回查四类财报近十天的披露，19:37 为备用时段。
  GitHub 可能推迟调度。不能确认主任务成功时，备用任务会重新检查数据。
- 融资融券允许滞后一个交易日，互联互通缺报时保留原日期并告警。无成交的可转债
  仅在成交量、成交额和开高低价全部为零且收盘价有效时将开高低价置空。
  同一财报主键的冲突记录不入库，保留历史，输出冲突行数。可选披露源不可用时也会告警。
- 兼容目录 `market_data` 只追加。原有分片消失、内容改变或快照校验失败时停止发布。
  年份未变更的分区沿用原版本。校验新版本、旧库兼容文件和清单后最后写入并回读
  `snapshots/CURRENT`。不要把按年导出的副本叠加到已有的季度或月度分片目录。
- 日常手动运行保持 `candidate` 为空。`dry_run=true` 只在临时环境验收。
  首次迁移由 `prepare-fulla-v2.yml` 暂存，确认清单后才可在无指针时显式选用候选快照。
  已发布的指针禁止用不同候选快照替换。
- `fulla-status.yml` 用于只读检查当前版本文件齐全性和累计占用，`verify-fulla-feeds.yml`
  用临时副本回放近期数据。历史快照不会自动删除。通用本地入口仍为 `scripts/routine_update.py`。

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
