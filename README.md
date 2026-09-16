# Quant Data Platform

`quant-data-platform` (Python package `qdata`) is the standalone data base layer for
quantitative research: contract-driven, read/write separated, reproducible by snapshot,
and explicit about what is missing.

## 当前状态

v1 内核已经通电：数据只能通过一条写链路进入快照，读路径不联网、不写盘、按快照固定。

```text
Provider.fetch -> RawArtifact(+manifest) -> raw gate -> binding normalize
  -> deterministic merge -> contract gate -> dataset gate
  -> Materializer(原子发布) -> publish gate -> Catalog 原子提交 -> Snapshot
                                                                    |
                                                DataClient.query ---+  (只读)
```

已实现并有测试锁定：

| 能力 | 说明 |
|---|---|
| `DataQuery` / `DataResult` | 6 种状态 + Coverage + provenance，不再用裸 DataFrame 表达一切 |
| Snapshot Catalog | 内容寻址版本、原子目录发布、`current` 指针、`--no-publish` 提交 |
| Coverage | 按交易日历核对缺口；核不了就说核不了，不谎称 COMPLETE |
| PIT | `knowledge_time` 按业务键取最新修订；PIT 数据集缺 `knowledge_time` 直接报错 |
| 多源治理 | 角色 + 优先级排序，低阶只补洞不覆盖，冲突入账本 |
| 质量门 | raw / contract / dataset / publish 四层，全部写入 `quality_results` |
| 持久台账 | `ingestion_runs` / `ingestion_tasks` / `source_attempts` / `conflicts` / `retention_refs` |
| 复权 | 未复权 OHLCV + 独立 `adj_factor` + 查询期变换，锚点由快照决定 |
| Instrument master | `uuid5` 确定性 ID、provider alias、歧义报错 |
| 运维 CLI | `datasets / describe / query / snapshots / status / ingest / migrate / verify / gc` |

## 快速开始

```bash
pip install -e '.[dev]'
python -m pytest -q
```

读取（不联网、不写盘）：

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

## 采集

```bash
qdata --root ./data ingest stock_daily adj_factor --start 2026-09-01 --end 2026-09-11 --dry-run
qdata --root ./data ingest stock_daily adj_factor --start 2026-09-01 --end 2026-09-11
qdata --root ./data status stock_daily
```

写命令退出码可被调度器区分：`0` 完成，`2` 部分完成，`3` 失败，`4` 用法错误。

## 从旧 Parquet 目录迁移

```bash
qdata --root ./data migrate /path/to/analysis_v2/data_cache/market_data --dry-run
qdata --root ./data migrate /path/to/analysis_v2/data_cache/market_data
qdata --root ./data verify --legacy /path/to/analysis_v2/data_cache/market_data --datasets stock_daily
```

`verify` 输出逐字段差异报告（主键、dtype、数值容差、单边多余行），
这是切 Reader 之前必须先拿到的东西。迁移进来的数据字段状态一律标
`UNKNOWN_LEGACY`——旧数据没有 provenance，不伪造。

## Provider

Provider SDK 是可选依赖，按需安装：

```bash
pip install -e '.[akshare,tushare]'
```

读路径永远不会 import 它们，`tests/api/test_read_path_isolation.py` 用子进程和
socket 拦截锁住了这一点。

## 迁移边界

`qdata.data` / `qdata.data_download` / `qdata.data_quality` 是从 `analysis_v2` 等价搬迁
过来的实现，目前只作为迁移期的旧链路和 `LegacyRouterProvider` 的后端，不属于 v1 公共 API。
`data/news` 的 NLP、策略池、概念映射等业务模块仍随副本保留，应在切换完成后移回研究层。

设计文档见 [`docs/design/`](docs/design/)，当前进度与剩余工作见
[`docs/design/v1_kernel_status.md`](docs/design/v1_kernel_status.md)。
