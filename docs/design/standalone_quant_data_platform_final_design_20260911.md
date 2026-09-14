# 独立量化数据底座终极设计

> 日期：2026-09-11  
> 状态：讨论稿 / 架构决策基线  
> 暂定项目名：`quant-data-platform`  
> 暂定 Python 包名：`qdata`  
> 目标使用方：`analysis_v2`、策略研究项目、网站/API、Agent/LLM、临时分析脚本

> **实施顺序修订**：本文描述的是独立后的目标架构，不作为第一步重写清单。
> 实际执行采用“先等价迁移、后架构升级”，详见
> [migration_first_extraction_design_20260911.md](migration_first_extraction_design_20260911.md)。

## 0. 一句话结论

不要再做一个“更大的 AKShare 包装器”，也不要把 `analysis_v2/data` 原样搬到新仓库。

最终应建设一个**独立、契约驱动、读写分离、可追溯、可按快照复现的量化数据产品**：

- 对使用者只暴露统一的 Dataset/Query 语义，不暴露供应商函数差异；
- 对采集者以 Source Plugin 接入 AKShare、Tushare、JoinQuant 等来源；
- 所有网络响应先落不可变 Raw Artifact，再生成版本化 Canonical Snapshot；
- 多源不是“报错就换一个”，而是按数据集显式配置主源、补全源、校验源和冲突规则；
- Python 库是第一接口，CLI 是运维接口，HTTP/Arrow 服务是可选部署形态；
- `analysis_v2` 最终只依赖 `qdata`，不再拥有下载、Schema、存储和多源路由实现。

这不是一次推倒重写。现有 `analysis_v2` 已经积累了大量可复用能力，正确做法是**抽取稳定概念、重写耦合边界、双跑迁移**。

---

# 第一部分：先讨论原则与考虑点

## 1. 先明确底座解决什么问题

数据底座的核心产物不是“成功调用了某个接口”，而是：

> 在给定知识时间和数据快照下，以稳定字段、稳定主键和明确来源，返回可复现的数据结果，并能说明缺了什么、为什么缺、由谁提供、何时获取、是否可信。

因此底座必须同时解决六类问题：

1. **语义统一**：同一业务数据只有一个对外名称、主键、单位和时间语义；
2. **多源治理**：来源能力可发现、选择规则可解释、冲突可审计；
3. **可靠采集**：限流、重试、分页、断点、部分成功和失败分类；
4. **可靠存储**：幂等写、原子发布、版本快照、可回滚、可重建；
5. **可靠读取**：查询不隐式联网，缺失不伪装成空表，研究可固定快照；
6. **质量治理**：Schema、完整性、新鲜度、跨源一致性、PIT 防未来函数。

不属于底座核心的内容：因子、指标、选股池、策略、新闻情感、报告、回测和业务评分。它们是数据消费者或派生数据生产者。

## 2. 十条设计原则

### 原则 1：以业务数据集为中心，不以供应商函数为中心

对外概念是 `stock_daily`、`financial_income`、`index_components`，不是
`ak.stock_zh_a_hist` 或 `pro.daily`。

供应商函数只是某个 Dataset 的一个 Binding。新增或替换供应商不应修改使用方代码。

### 原则 2：读写必须物理和语义分离

```text
读取已发布数据 = DataClient / Snapshot
联网下载原始数据 = SourcePlugin
下载并发布正式数据 = IngestionService
```

禁止 `read_or_fetch()`、`cache_first=True`、缓存未命中自动联网等接口。研究代码必须能从函数名和对象类型判断是否联网、是否写盘。

### 原则 3：统一接口不等于一个巨型基类

当前约 3,020 行的 `AbstractDataSource` 已证明：把所有数据能力做成一棵 Mixin/ABC 继承树，会导致可选能力、默认实现、路由注册和返回类型彼此牵连。

终态应是：

- 一个稳定的通用查询协议；
- 少量按领域组织的便利门面；
- Provider 通过声明式 Binding 注册真实能力；
- 没有 Binding 就是 `unsupported`，不靠调用后抛 `NotImplementedError` 判断。

### 原则 4：Raw 不可变，Canonical 可重建，Snapshot 可复现

网络响应必须先形成带 Manifest 的 Raw Artifact。字段映射错了，修 Binding 后从 Raw 重新物化；不能为了修一个单位转换再次请求供应商。

Canonical 只能通过一次原子 Commit 发布。研究任务固定 `snapshot_id`，运行期间看不到一半旧、一半新的分区。

### 原则 5：多源策略显式、确定、可审计

“主源失败后尝试下一个”只适用于网络任务调度，不足以定义数据真值。

每个 Dataset 必须声明：

- 权威主源；
- 缺行/缺字段的补全源；
- 仅用于比对的校验源；
- 允许覆盖的条件；
- 数值冲突容差；
- 无法决胜时的处理方式。

同一批输入无论并发完成顺序如何，必须得到同一个 Canonical checksum。

### 原则 6：空数据、失败和缺失是三种状态

空 `DataFrame` 不能同时代表：没有业务记录、请求失败、来源不支持、缓存缺失或字段不存在。

至少需要区分：

- `complete`：查询范围完整，可包含 0 行；
- `partial`：返回了一部分，Coverage 明确缺口；
- `missing`：本地没有可发布数据；
- `unsupported`：该 Source 不支持；
- `transient_error` / `permanent_error`：来源调用失败；
- `authoritative_empty`：能证明业务上确实为空。

### 原则 7：时间语义是一等公民

量化研究不能只有一个模糊的 `date`。不同 Dataset 按需定义：

- `event_time`：业务事件发生时间；
- `period_end`：财报所属报告期；
- `published_at`：来源公布时间；
- `available_at`：系统可供研究使用的最早时间；
- `observed_at`：本次从供应商观察到的时间；
- `ingested_at`：进入底座的时间；
- `snapshot_committed_at`：Canonical 发布的时间。

PIT 查询由 `knowledge_time` 约束，存储快照由 `snapshot_id` 约束，两者不能共用一个 `as_of` 偷换概念。

### 原则 8：契约、来源映射、运行计划三权分立

三类配置变化频率和所有者不同，不能继续塞进一个 Schema 对象：

```text
DatasetContract  定义对外字段、主键、单位、时间、版本和不变量
ProviderBinding  定义来源 endpoint、原字段映射、转换和真实能力
IngestionPlan    定义何时更新、范围、并发、预算和质量门槛
```

### 原则 9：先库后服务，先本地后分布式

当前主要场景是 Python 研究与本地 Parquet/DuckDB。第一阶段不应为了“平台感”引入 Kafka、Spark、Kubernetes 或复杂微服务。

但所有能力通过 Port/Protocol 隔离，使存储可从本地文件升级到对象存储/Iceberg，执行可从进程内升级到任务队列，而不改变公共查询契约。

### 原则 10：迁移成功比架构漂亮更重要

必须双跑、可回滚、先切 Reader 再切 Writer。禁止一次性移动 6 万行数据代码后再统一测试。

## 3. 关键取舍

| 议题 | 推荐决策 | 原因 |
|---|---|---|
| 通用接口 | Dataset + typed Query | 稳定、可扩展，不随表数量膨胀 |
| 便利接口 | `client.market.daily(...)` 等薄门面 | 保留易用性，但最终委托通用 Query |
| 默认读取 | 只读已发布 Snapshot | 可复现、无隐藏副作用 |
| 在线实时 | 独立 LiveClient/SourcePlugin | 实时与历史缓存语义不同 |
| 本地存储 | Parquet + DuckDB + Snapshot Catalog | 复用现有经验、部署简单 |
| 云端扩展 | StorageBackend 支持 S3/OSS；达到并发阈值后考虑 Iceberg | 不提前支付分布式复杂度 |
| DataFrame | SDK 可 `to_pandas()`；内核优先 Arrow Table | 降低拷贝，便于跨语言与服务传输 |
| 多源合并 | Dataset 级策略，必要时字段级 provenance | 防止盲目覆盖和来源丢失 |
| Schema | 版本化 Contract，重大语义变化升 major | 防止同名字段悄悄变义 |
| 项目形态 | 独立仓库，插件仍可同仓开发 | 真正解除 `analysis_v2` 依赖 |

## 4. 明确不做什么

第一阶段不做：

- 覆盖 AKShare 的全部上千接口；
- 建设通用爬虫平台；
- 自动推断所有供应商字段语义；
- 自动把所有来源数据混成“共识价格”；
- 高频 Tick 流式撮合基础设施；
- 因子计算、策略、回测、NLP 和报告；
- 直接允许用户提交任意 SQL 到远程服务；
- 把旧目录整体复制后命名为 `v3`。

---

# 第二部分：当前进展与历史复盘

## 5. 四次尝试形成的能力阶梯

### 5.1 原生 AKShare：广度层

已有价值：

- 覆盖面广，能快速验证某类数据是否可获得；
- 供应商/网站访问细节丰富；
- 适合成为部分 Source Plugin 的底层依赖。

主要限制：

- 对外接口以来源函数命名，而不是稳定业务 Dataset；
- 中文/英文列、代码格式、时间和单位不统一；
- 上游网站变化会直接传导给调用者；
- 返回 `DataFrame` 本身不携带 Coverage、来源、版本和失败语义；
- 它是采集 SDK，不是可复现的数据底座。

结论：保留为来源之一，不把它当 Canonical API。

### 5.2 `akshare_analysis_tools` / V2：缓存代理层

已有价值：

- 尝试了接口分类、TTL 缓存、批量下载、重试和测试扫描；
- 暴露了“供应商接口太多，必须自动化盘点”的现实问题。

主要限制：

- 缓存键仍是 `func_name + params`，不是稳定 Dataset/主键；
- CSV + 文件 mtime TTL 不能表达分区 Coverage、修订和快照；
- 下载器、缓存和动态代理仍直接围绕 AKShare 函数；
- 静默吞掉缓存写入异常，无法作为可信数据系统；
- 测试报告的结论强于实际证据：`FINAL_TEST_REPORT` 写“1067 接口、100% 向后兼容”，但同目录进度报告仅完成 7/1067，最终报告列出的批量验证也只有 2 个测试。

结论：借鉴批量盘点工具，不继承其缓存模型和兼容性结论。

### 5.3 `akshare-one`：领域门面层

已有价值：

- 从供应商函数转向 `get_hist_data`、`get_realtime_data`、财务报表等使用者接口；
- 用 Provider + Factory 支持历史、实时、财务等领域的多实现；
- 开始统一 symbol、参数和返回列。

主要限制：

- 对外仍是一组不断增长的 `get_*` 函数；
- Factory 由中央字典维护，插件能力、版本和质量不可发现；
- 多源由调用者手选，缺少数据集级权威/补全/校验策略；
- 内存 TTL 缓存不支持持久快照、血缘和回放；
- 当前分析文档显示，14 类接口中多数仍只有单一来源，期货/期权主要依赖新浪；
- 仍以 AKShare/A 股用途为边界，不是独立通用底座。

结论：保留“领域便利门面”和简单 Provider SPI 的思想，升级底层语义。

### 5.4 `analysis_v2`：底座能力已成形，但边界未独立

当前已经存在：

- 107 个 Schema 注册；
- 149 处 `SourceBinding` 声明；
- AKShare、Tushare、BaoStock、JoinQuant、RiceQuant、BigQuant 等多源适配器；
- 自动注册与能力发现；
- 方法级路由、超时、重试、Circuit Breaker、内存缓存和字段补全；
- Parquet/DuckDB、Schema 对齐、主键合并、写入质量门；
- 数据同步计划、增量下载、回填和 CLI；
- 独立 `data_quality` 包和大量质量检查；
- 至少 66 个与 data/schema/store/router/provider 直接相关的测试文件。

2026-09-11 的聚焦验证结果：55 个注册表、Schema、存储读路径和 golden 测试中 54 个通过；1 个失败是 `daily` 计划把当天日期直接写入结果，而 golden 固定在 2026-07-30，说明计划生成仍受系统时间影响。单独执行这些测试还触发全仓 coverage 阈值失败，这是测试运行配置问题，不是这 55 项功能全部失败。

但当前实现仍有明显耦合：

- 数据相关五个目录约 68,508 行 Python；
- `AbstractDataSource` 约 3,020 行；
- `AKShareDataSource` 约 6,477 行；
- `TushareDataSource` 约 4,120 行；
- `DataFetcher` 约 3,881 行；
- `StorageDataSource` 约 1,968 行；
- Router 同时负责在线来源、重试、缓存、字段合并和健康统计；
- Adapter 内仍混有读取本地存储、fallback、派生计算和业务兼容逻辑；
- Schema、Data Contract、Provider Binding、同步计划之间仍有重叠；
- `data/news` 包含 NLP 评分等业务逻辑，不应进入数据底座；
- 仓库中至少出现根级、包内和 evaluation 下多个 `data_cache` 目录；
- 核心健康计数主要是进程内状态，不能代替持久运行台账；
- 8 月 2 日已有 `data_platform` 稳定内核设计，但标记为“尚未开发”，当前也不存在该目录。

结论：**能力积累已经足够，独立化尚未开始。** 现在最重要的不是增加来源，而是冻结边界并完成抽取。

## 6. 为什么之前几次没有成功

根因可以归为七项：

1. **目标漂移**：从“统一数据”滑向“覆盖更多接口”；
2. **抽象对象错误**：围绕供应商方法统一，而不是围绕业务 Dataset 统一；
3. **读写混合**：查询、联网、缓存和修复隐藏在同一个方法内；
4. **DataFrame 过度承载**：数据、状态、来源、缺口和版本都被压扁成一个表；
5. **多源只有 fallback，没有真值治理**：能返回不等于可互换；
6. **缺少可证伪验收**：接口数量和“测试通过”成为目标，缺少快照、幂等、PIT、故障恢复等系统级验收；
7. **迁移边界不清**：有时做独立工具，有时继续依赖 `analysis_v2.core`，最终没有形成真正独立的发布单元。

---

# 第三部分：终极方案

## 7. 目标架构

```mermaid
flowchart TB
    subgraph Consumers[使用方]
        AV2[analysis_v2]
        NB[Notebook / Script]
        WEB[Web / Agent / Other Language]
    end

    subgraph Interfaces[稳定接口]
        SDK[Python SDK]
        CLI[CLI]
        HTTP[REST Control API + Arrow Data API]
    end

    subgraph Kernel[qdata Stable Kernel]
        QUERY[Query + Snapshot]
        CONTRACT[Dataset Contract Registry]
        CATALOG[Catalog + Commit]
        QUALITY[Quality + Coverage]
        INGEST[Planner + Coordinator + Materializer]
    end

    subgraph Storage[存储]
        RAW[Immutable Raw Artifacts]
        CANON[Canonical Snapshot Partitions]
        META[Catalog / Manifest / Provenance]
    end

    subgraph Plugins[来源插件]
        TS[Tushare]
        AK[AKShare endpoints]
        JQ[JoinQuant]
        MORE[Other sources]
    end

    AV2 --> SDK
    NB --> SDK
    WEB --> HTTP
    CLI --> INGEST
    SDK --> QUERY
    HTTP --> QUERY
    QUERY --> CATALOG
    QUERY --> CANON
    QUERY --> QUALITY
    INGEST --> Plugins
    Plugins --> RAW
    RAW --> INGEST
    CONTRACT --> INGEST
    INGEST --> CANON
    INGEST --> META
    CATALOG --> META
```

核心数据流：

```text
IngestionPlan
  -> DownloadTask
  -> SourcePlugin.fetch
  -> Raw Artifact + Request Manifest
  -> ProviderBinding.normalize
  -> Contract Validation
  -> Deterministic Multi-source Merge
  -> Staged Partitions
  -> Quality Gate
  -> Atomic Catalog Commit
  -> Published Snapshot
  -> DataClient.read
```

## 8. 独立仓库与包结构

```text
quant-data-platform/
├── pyproject.toml
├── src/qdata/
│   ├── __init__.py                 # 仅导出冻结公共 API
│   ├── api/                        # DataClient、Query、Result、便利门面
│   ├── contracts/                  # DatasetContract、字段与版本
│   ├── catalog/                    # Snapshot、Commit、Manifest、Provenance
│   ├── storage/                    # Local Parquet/DuckDB；可选 Object Store
│   ├── ingestion/                  # Plan、Task、Coordinator、Materializer
│   ├── providers/                  # Plugin SPI、Binding、错误分类、限流
│   ├── quality/                    # 写前门、Coverage、Freshness、Diff
│   ├── reference/                  # instrument、calendar、symbol alias
│   ├── cli/                        # SDK 的薄包装
│   └── service/                    # 可选 FastAPI/Arrow 服务
├── plugins/
│   ├── qdata-source-tushare/
│   ├── qdata-source-akshare/
│   └── qdata-source-joinquant/
├── tests/
│   ├── contract/
│   ├── fault_injection/
│   ├── compatibility/
│   └── fixtures/
└── docs/
```

初期为降低维护成本，插件可以与主项目同仓；但它们作为独立 Python entry point 注册，依赖通过 extras 安装：

```bash
pip install 'quant-data-platform[akshare,tushare]'
```

### 8.1 依赖方向

```text
api -> contracts + catalog + storage
quality -> contracts + catalog
ingestion -> contracts + catalog + storage + quality + provider SPI
source plugin -> contracts + provider SPI + 第三方 SDK
service/cli -> public api + ingestion
```

`qdata` 永远禁止 import `analysis_v2`。`analysis_v2` 只能单向依赖 `qdata`。

## 9. 六个稳定核心概念

### 9.1 DatasetContract

Dataset 是对外最小治理单元。Contract 至少包含：

```python
DatasetContract(
    name="stock_daily",
    version="1.0.0",
    primary_key=("instrument_id", "trade_date"),
    fields=(...),
    partition_by=("trade_year",),
    event_time_field="trade_date",
    available_time_field=None,
    adjustment_policy="raw_prices_plus_adj_factor",
    invariants=(...),
)
```

字段必须定义 dtype、nullable、单位、币种/量纲、枚举、描述和兼容性策略。重大含义、主键、单位或时间语义变化升 major；新增 nullable 字段可升 minor。

### 9.2 ProviderBinding

Binding 是一个明确 endpoint 到一个 Dataset 的映射：

```python
ProviderBinding(
    source_id="akshare.eastmoney.stock_zh_a_hist",
    provider_family="akshare",
    upstream="eastmoney",
    dataset="stock_daily",
    endpoint="stock_zh_a_hist",
    request_shape="one_instrument_date_range",
    field_map={"日期": "trade_date", "成交量": "volume"},
    converters={"volume": lots_to_shares},
    capabilities=Capability(...),
    version="1.2.0",
)
```

AKShare 是 SDK 品牌，不一定是真正上游。若 AKShare 内部调用东方财富、腾讯或新浪，应使用不同 `source_id`，否则 provenance 是假的。

### 9.3 RawArtifact

每次规范化请求都有 `request_id`；重试有独立 `attempt_id`。Raw 目录 append-only：

```text
raw/<source_id>/<dataset>/request_id=<id>/
├── part-00000.parquet|json
└── artifact_manifest.json
```

Manifest 记录请求范围、状态、行数、checksum、原始 Schema 指纹、Binding/SDK 版本、分页信息、时间、错误类型和脱敏后的诊断。Token、Cookie、完整 Header 不得写入。

### 9.4 CanonicalSnapshot

Canonical 是通过 Contract 和质量门的数据。一个 Snapshot 是一组不可变分区版本和一条 Commit Record；只有 current pointer 原子切换后才对读者可见。

### 9.5 DataQuery

通用查询只表达 Dataset、范围、列和白名单谓词，不携带 Source：

```python
DataQuery(
    dataset="stock_daily",
    instruments=("XSHG:600000",),
    start="2025-01-01",
    end="2025-12-31",
    columns=("open", "high", "low", "close", "volume"),
    knowledge_time="2025-12-31T18:00:00+08:00",
)
```

### 9.6 DataResult

统一返回容器，而不是裸 `DataFrame`：

```python
DataResult(
    table=arrow_table,
    status="complete",
    coverage=coverage_report,
    snapshot_id="snap_...",
    contract_version="1.0.0",
    provenance=provenance_ref,
    warnings=(),
)
```

SDK 提供 `to_pandas()`、`to_polars()` 和 `to_arrow()`。

## 10. 对外接口设计

### 10.1 Python 读取库：首要接口

```python
from qdata import DataQuery, open_client

client = open_client("./data")

result = client.read(
    DataQuery(
        dataset="stock_daily",
        instruments=("XSHG:600000", "XSHE:000001"),
        start="2026-01-01",
        end="2026-06-30",
        columns=("close", "volume"),
    )
)

assert result.status == "complete"
df = result.to_pandas()
```

固定快照：

```python
snapshot = client.snapshot("snap_20260911_001")
prices = snapshot.market.daily(
    instruments=["XSHG:600000"],
    start="2026-01-01",
    end="2026-06-30",
    adjust="qfq",
)
```

领域便利接口必须是薄包装：

```text
snapshot.market.daily(...)       -> DataQuery("stock_daily")
snapshot.financial.income(...)   -> DataQuery("financial_income")
snapshot.reference.calendar(...) -> DataQuery("trading_calendar")
```

不为每个新 Dataset 扩充顶层 `get_*` 命名空间。

### 10.2 Python 采集库

```python
from qdata.ingestion import open_ingestion

ingestion = open_ingestion("./data")

plan = ingestion.plan(
    datasets=("stock_daily", "adj_factor"),
    start="2026-09-01",
    end="2026-09-11",
    mode="incremental",
)

print(plan.estimate())
receipt = ingestion.run(plan, resume=True)
```

维护动作明确区分：

- `sync`：按计划补足目标 Coverage；
- `backfill`：大范围历史补全；
- `refresh_raw`：供应商修订，重新联网；
- `rematerialize`：字段映射/合并规则修复，不联网；
- `repair`：按缺口或质量问题定向重建；
- `verify`：双源比对，默认不修改 Canonical。

### 10.3 CLI：人和调度器的运维接口

```bash
qdata catalog datasets
qdata catalog describe stock_daily
qdata query stock_daily --symbols XSHG:600000 --start 2026-01-01 --end 2026-06-30
qdata sync daily --as-of 2026-09-11 --dry-run
qdata backfill stock_daily --start 2010-01-01 --end 2026-09-11 --resume
qdata verify stock_daily --date 2026-09-10 --sources tushare.daily,akshare.eastmoney.stock_zh_a_hist
qdata quality status stock_daily
qdata snapshot list
```

所有写命令支持 `--dry-run`、`--resume`、`--json`、预算限制和结构化退出码。`help/list/describe` 不加载重型 SDK、不联网、不创建目录。

### 10.4 服务接口：可选部署，不是内核依赖

控制面使用 REST：

```text
GET  /v1/datasets
GET  /v1/datasets/{name}
GET  /v1/snapshots
POST /v1/query
POST /v1/ingestion/plans
POST /v1/ingestion/runs
GET  /v1/ingestion/runs/{run_id}
GET  /v1/quality/{dataset}
```

数据面默认返回 Arrow IPC Stream；小结果可协商 JSON。大规模或跨语言高吞吐确有需要时再增加 Arrow Flight，不在第一阶段同时维护 REST、GraphQL、gRPC 三套协议。

写接口必须与读接口分权；研究者默认只有读已发布 Snapshot 的权限。

## 11. Instrument 与代码统一

不能只做字符串补后缀。建立独立 Reference Domain：

```text
instrument_master
instrument_alias
trading_calendar
universe_membership
corporate_action
```

内部主键使用稳定 `instrument_id`；`XSHG:600000`、`600000.SH`、`sh600000` 等都是带来源和有效期的 alias。代码复用、退市、换市场或指数/基金同码时，不依赖字符串猜测。

查询 SDK 可接受常见 alias，但解析结果必须唯一；歧义时返回明确错误，不静默猜市场。

## 12. 行情与复权口径

`stock_daily` 的 Canonical 物理口径固定为未复权 OHLCV；`adj_factor` 是独立 Dataset。`qfq/hfq` 是 Snapshot 上的确定性只读变换。

这解决两个问题：

- 不把不同供应商、不同请求窗口的复权锚点混入同一主键；
- 修正复权算法时可以重算视图，不必重新下载原始行情。

复权结果需记录 factor Dataset 的 snapshot、算法版本和锚点日期。

## 13. 多源支持的最终模型

### 13.1 来源的四种角色

| 角色 | 用途 | 是否默认请求 |
|---|---|---|
| authoritative | 该 Dataset/字段的权威主源 | 是 |
| supplement | 主源缺行或缺字段时补全 | Coverage 有缺口时 |
| verification | 抽样或专项一致性检查 | 否 |
| emergency | 主源服务故障时维持时效 | 明确降级模式下 |

来源优先级不能只按品牌全局排序，应允许按 Dataset、字段、日期范围和市场配置。例如历史行情的主源与实时快照的主源可以不同。

### 13.2 合并规则

默认确定性顺序：

```text
显式权威修订
> 质量状态
> Dataset/字段来源优先级
> provider revision
> observed_at
> request_id
```

低优先级来源只补 `ABSENT` 或 `INVALID`，不覆盖高优先级有效值。超过容差的冲突默认保留现有权威值、记录证据并把运行标为 `partial`，不自动平均。

### 13.3 Provenance

每个分区记录默认来源；发生字段级补全/覆盖/冲突时写稀疏 sidecar：

```text
canonical/<dataset>/<partition-version>/data.parquet
canonical/<dataset>/<partition-version>/field_state.parquet
canonical/<dataset>/<partition-version>/provenance.json
```

字段状态区分 `VALUE`、`VALID_NULL`、`ABSENT`、`INVALID`、`UNKNOWN_LEGACY`。不能再用 NaN 猜测来源是否覆盖。

## 14. 存储与 Catalog

### 14.1 第一阶段

- 数据文件：Parquet；
- 进程内查询：DuckDB + Arrow；
- 路径访问：`fsspec` 风格 StorageBackend；
- 元数据：轻量 Snapshot Catalog（本地 SQLite 或事务化元数据文件二选一）；
- 分区：由 DatasetContract 声明，不让业务代码拼路径；
- 写入：临时版本 -> 校验 -> Commit Record -> 原子更新 current pointer。

### 14.2 什么时候升级 Iceberg

满足以下任一条件再评估 Iceberg，而不是一开始就引入：

- 多个独立 Writer 并发提交成为常态；
- 数据进入对象存储并需要跨引擎 time travel；
- 单表达到大量小文件且 compaction/partition evolution 成为主要运维成本；
- 需要 Spark/Flink/Trino 等多计算引擎共享事务表。

公共 DataClient 和 Contract 不因底层升级而变化。

## 15. 数据质量与可观测性

### 15.1 四层质量门

1. **Raw 门**：请求成功状态、checksum、分页完整性、原 Schema 指纹；
2. **Contract 门**：字段、dtype、主键、单位转换、枚举、时间范围；
3. **Dataset 门**：重复键、Coverage、连续性、值域、横截面异常；
4. **Publish 门**：与上一 Snapshot 的行数/缺失/分布变化，多源冲突是否超阈值。

### 15.2 每个 Dataset 的状态面板

至少持久记录：

- 最新业务日期、最新采集时间、最新 Snapshot；
- 期望/实际主键 Coverage；
- 必填字段 Coverage；
- 重复键和无效值数量；
- 各 Source 成功率、延迟、限流和 Schema drift；
- 多源冲突率；
- 最近成功/失败 Run 及可重试任务。

进程内 Circuit Breaker 可保留，但它不是质量台账的替代品。

### 15.3 SLO 示例

SLO 按 Dataset 配置，不做一刀切：

```text
stock_daily：交易日收盘后 T+X 完成；预期 universe Coverage >= 99.9%；重复主键 = 0
financial_income：published_at 不晚于来源；PIT 字段覆盖 = 100%；主键唯一
trading_calendar：未来一年覆盖；双源节假日冲突 = 0
```

阈值必须在跑数前版本化，不能看到异常后临时放宽。

## 16. 配置、凭证与许可

- 凭证通过环境变量、Secret Store 或调用方注入，不写 Contract/Manifest；
- 日志和错误统一脱敏；
- Provider Plugin 声明许可、缓存和再分发约束；
- Raw/Canonical 分别配置 retention class；
- 公开 fixture 必须脱敏且确认供应商许可；
- Source 的限流预算按 endpoint + credential scope 共享，不能每个 worker 各算一份额度。

## 17. 从 `analysis_v2` 抽什么，不抽什么

### 17.1 应抽取并重构

| 现有能力 | 终态位置 | 处理方式 |
|---|---|---|
| `schemas/` | `qdata.contracts` | 拆开 Contract 与运行参数，补版本/单位/时间语义 |
| `core/store` | `qdata.storage/catalog` | 保留 Parquet/DuckDB 经验，重做 Snapshot Commit 边界 |
| `data/contracts`、`_registry` | `qdata.contracts/providers` | 合并重复事实源，改为显式不可变 Registry Snapshot |
| 各远程 adapter | source plugins | 只保留单 endpoint 远程调用，去掉本地读、业务派生和内部 fallback |
| `data_download` | `qdata.ingestion` | 用通用 Planner/Coordinator 替代中央巨型 handler |
| 通用 normalize | Binding + Materializer | 每个字段映射只保留一处 |
| `data_quality` 通用规则 | `qdata.quality` | 保留纯数据质量能力，去掉研究业务判断 |

### 17.2 应留在 `analysis_v2`

- factors、indicators、signals、backtesting、evaluation；
- 股票池/策略 universe 的业务定义；
- 新闻情感、LLM 打分、主题/概念推理；
- 因子 Panel 的业务派生与评分；
- 面向研究流程的 CLI 编排。

新闻原文、公告原文可由底座采集；情感和事件标签属于派生 Dataset，可由 `analysis_v2` 生产后通过受控 Writer 发布，但不进入 source plugin。

## 18. `analysis_v2` 最终接入方式

```python
# analysis_v2 的运行入口固定数据快照
from qdata import open_client

data_snapshot = open_client(settings.QDATA_URI).snapshot(
    committed_at_or_before=run_context.started_at,
)

research_context = ResearchContext(data=data_snapshot)
```

旧接口通过兼容门面过渡：

```text
analysis_v2.data.get_stock_daily
  -> LegacyDataFacade
  -> qdata Snapshot.market.daily
```

兼容门面只读，不联网。需要实时数据的调用点机械迁移到显式 LiveClient；需要补数据的入口迁移到 Ingestion API。

`analysis_v2` 最终只保留：

```text
analysis_v2/data/
├── __init__.py        # qdata 兼容导出，带废弃周期
├── requirements.py    # 研究模块的数据需求声明
└── derived/           # 仅 analysis_v2 自有派生数据生产逻辑
```

## 19. 独立完成后的升级路线

本节仅在现有数据功能已经等价迁入独立项目、`analysis_v2` 已通过兼容层使用独立包后执行。
第一阶段的物理迁移、依赖拆解和兼容切换以迁移优先设计为准。

### Phase 0：冻结事实清单

产物：

- Dataset/Schema/Binding/路径/调用方 inventory；
- “一份事实由谁拥有”的映射；
- 当前 Reader、Writer、隐式联网调用点清单；
- 旧系统 golden fixture 和基线性能。

退出条件：每个试点字段都能回答 Contract、来源映射、写入者和消费者在哪里。

### Phase 1：建立独立 Stable Kernel

先实现：Contract、Query、Result、Raw Manifest、Catalog Commit、StorageBackend、Provider SPI 和依赖边界测试。不接生产入口。

退出条件：新包可在没有 `analysis_v2` 的干净环境安装和运行；读取路径经测试证明不联网、不写盘。

### Phase 2：最小闭环

首批 Dataset：

- `instrument_master` / `instrument_alias`；
- `trading_calendar`；
- `stock_daily`；
- `adj_factor`；
- `stock_valuation`。

首批 Source：Tushare + 真实上游身份拆分后的 AKShare endpoint。

退出条件：固定 fixture 能完成 Raw -> Canonical -> Snapshot -> Query；重放确定、重复执行幂等。

### Phase 3：多源与故障闭环

实现缺口补全、字段 provenance、冲突报告、限流、重试、checkpoint 和故障注入。

退出条件：分页中断、磁盘满、进程崩溃、Commit 前失败和两个 Run 交错时，旧 Snapshot 始终可读且恢复后不漏不重。

### Phase 4：独立双跑

旧链只读固定快照；新链写隔离目录。比较主键、字段、dtype、数值容差、复权结果、Coverage、PIT 和性能。

退出条件：连续一个约定观察周期达到预先冻结的 Dataset 验收阈值。

### Phase 5：先切 Reader

`analysis_v2` 的 LegacyDataFacade 指向 `qdata` Snapshot，旧 Writer 仍保留。通过配置指针可立即回滚 Reader。

退出条件：研究、因子、回测和主要 CLI 的 compatibility suite 通过。

### Phase 6：再切 Writer

调度任务改用 `qdata ingestion`；任何时刻只允许一个正式 Writer。旧 Writer 保留一个发布周期但默认关闭。

退出条件：日常更新、回填、修复、重物化、恢复和审计闭环稳定。

### Phase 7：清理双事实源

删除旧 adapter、router、fetcher、重复 Schema 和兼容 shim。禁止长期保留两套可写实现。

## 20. 验收标准

### 20.1 架构

- `qdata` 不 import `analysis_v2`；
- 新增 Source/Dataset 不修改 Stable Kernel；
- DataClient 读取不触发网络、SDK import 或写盘；
- Source Plugin 不读取或提交 Canonical；
- 每个 Canonical 字段只有一个 Contract，每个 source-native 映射只有一个 Binding。

### 20.2 正确性

- 主键重复为 0；
- 空、缺失、部分成功、失败和 unsupported 可区分；
- 同一 Raw 输入的任意任务顺序产生相同 checksum；
- Snapshot 固定后结果不随新任务发布而变化；
- 财务/事件类 Dataset 通过 PIT 测试，无未来数据泄漏；
- qfq/hfq 对固定 fixture 有 golden 结果。

### 20.3 可靠性

- 重复运行幂等；
- 任务可 resume；
- 分区写完但 Commit 未发布时对读者不可见；
- Raw 可重放、Canonical 可重建；
- 跨进程锁和 current pointer 支持故障恢复；
- 所有失败进入持久 Run/Task 台账，不靠日志人工猜测。

### 20.4 兼容与性能

- 试点 Dataset 的旧/新读结果差异有逐字段报告；
- `analysis_v2` 核心研究流程通过兼容测试；
- 单分区读取不显著劣于当前 DuckDB/Parquet 基线；
- 批量 Panel 查询优于逐 symbol 调用；
- provenance sidecar 的体积和读取开销有预算上限。

## 21. 开发前需要冻结的决策

只有以下几项值得在编码前讨论并形成 ADR：

1. 正式项目名、包名和仓库位置；
2. 本地 Catalog 选择 SQLite 还是纯文件事务目录；
3. Canonical 根目录是否长期独立，还是切换后复用当前 `data_cache/market_data`；
4. `instrument_id` 的生成和 alias 有效期规则；
5. 首批 AKShare endpoint 的真实上游、历史能力和数据许可；
6. FieldState sidecar 的 long-form Parquet 与压缩 bitmap 的基准选择；
7. Writer 是否需要进程外服务化；若当前只有单机调度，第一阶段不服务化。

这些决策之外，不应再以“设计还没完美”为由延迟最小闭环。

## 22. 推荐的第一批交付

第一批不要交付 20 个 Provider，而应交付以下可验证闭环：

1. 独立 `qdata` 仓库骨架和 import boundary；
2. 5 个 Reference/Market Dataset Contract；
3. Tushare 与一个明确上游的 AKShare Binding；
4. Raw Artifact、Materializer、Catalog Commit、DataClient；
5. 固定 fixture、幂等、快照、PIT、复权、故障注入测试；
6. `analysis_v2` 只读兼容门面；
7. 一份旧/新双跑差异报告。

完成这七项后，底座才算“成立”。此后增加表和来源只是扩展工作，不再修改内核。

---

# 最终判断

现状不是从零开始：Schema、Provider、存储、下载、质量和测试能力都已经在 `analysis_v2` 中存在，甚至已有一份方向正确的稳定内核设计。真正缺失的是**独立发布边界、稳定公共协议和一次严格的迁移执行**。

终极方案的关键不是“统一所有函数”，而是统一三件事：

1. **Dataset Contract**：对外语义唯一；
2. **Snapshot Catalog**：读取结果可复现；
3. **Provider Binding + Provenance**：多源关系透明可审计。

只要这三项成为唯一事实源，AKShare、Tushare 或未来任何数据源都只是可替换插件；`analysis_v2` 也才能真正从数据基础设施中解耦，回到因子、策略和研究本身。
