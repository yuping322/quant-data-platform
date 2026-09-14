# `analysis_v2` 数据子系统迁移优先技术设计

> 日期：2026-09-11  
> 状态：讨论稿 / 第一实施基线  
> 关联目标架构：[standalone_quant_data_platform_final_design_20260911.md](standalone_quant_data_platform_final_design_20260911.md)

## 0. 本次修正

实施顺序明确改为：

```text
第一阶段：等价迁移
analysis_v2 内的数据基础设施
-> 独立 qdata 项目
-> analysis_v2 改为依赖 qdata
-> 功能、接口、数据文件和运行行为尽量不变

第二阶段：独立评估
在 qdata 内盘点问题、建立基线、确定升级优先级

第三阶段：逐项升级
统一查询、读写分离、快照、多源治理、PIT、服务接口等
```

第一阶段不是架构重写。它只解决三个问题：

1. 数据代码有独立仓库和发布单元；
2. 数据项目不再依赖 `analysis_v2`；
3. `analysis_v2` 的业务模块通过依赖和兼容门面继续使用原功能。

只有这三项验收通过后，才开始修改数据语义和公共接口。

---

# 第一部分：第一阶段只做等价迁移

## 1. 迁移目标与不变量

### 1.1 目标

- 建立独立仓库 `quant-data-platform`，Python 包暂名 `qdata`；
- 迁移现有 Schema、Store、数据源、Router、下载、同步和数据质量能力；
- 新项目能独立安装、独立测试、独立执行数据同步；
- `analysis_v2` 只依赖 `qdata`，不再实现数据基础设施；
- 尽可能保留现有类名、函数签名、返回类型、配置项、目录结构和 CLI 语义；
- 保留 Git 历史或至少保留来源文件与原 commit 的追溯关系。

### 1.2 迁移阶段的不变量

第一阶段禁止顺手做以下改变：

- 不把所有 `get_*` 改成新的 Query API；
- 不改变当前 Router 的来源优先级；
- 不改变当前缓存命中、在线 fallback 或重试行为；
- 不重新定义字段和单位；
- 不迁移现有 Parquet 数据目录；
- 不引入新的 Snapshot Catalog；
- 不改成 Arrow 返回；
- 不引入 HTTP 服务；
- 不一次性拆小所有大型 Adapter；
- 不同时修复与迁移无关的历史数据问题。

发现问题先进入 `migration_findings.md`，除非它阻塞独立运行，否则留到迁移完成后处理。

## 2. “数据相关”不等于整个 `analysis_v2/data` 目录

当前目录中同时存在数据基础设施和研究业务逻辑。迁移边界按职责判断，不能按文件夹机械搬运。

判断规则：

> 如果模块的职责是获取、规范化、存储、查询或验证外部数据，它进入 `qdata`；如果模块定义投资池、计算因子/收益、做 NLP 推理或服务某个研究流程，它留在 `analysis_v2`。

## 3. 第一批迁移范围

### 3.1 整体迁移

| 当前路径 | 独立项目初始路径 | 第一阶段处理 |
|---|---|---|
| `analysis_v2/schemas/` | `qdata/schemas/` | 等价迁移，保留当前注册方式 |
| `analysis_v2/core/store/` | `qdata/store/` | 等价迁移 Parquet、DuckDB、Manager、质量门 |
| `analysis_v2/data/contracts/` | `qdata/data/contracts/` | 等价迁移，暂不合并重复定义 |
| `analysis_v2/data/_registry.py` | `qdata/data/_registry.py` | 保留 AutoRegistry 行为 |
| `analysis_v2/data/abstract_data_source.py` | `qdata/data/abstract_data_source.py` | 原样保留公共类与 Mixin |
| `analysis_v2/data/router.py` | `qdata/data/router.py` | 保留 Router、fallback、重试和缓存行为 |
| `analysis_v2/data/*_adapter.py` | `qdata/data/*_adapter.py` | 迁移全部现有数据源实现 |
| `analysis_v2/data/storage.py` | `qdata/data/storage.py` | 保留 StorageDataSource 行为 |
| `analysis_v2/data/normalize.py` | `qdata/data/normalize.py` | 保留当前参数和结果标准化 |
| `analysis_v2/data/field_merge.py`、`merge_configs.py` | `qdata/data/` | 保留当前字段补全行为 |
| `analysis_v2/data/session_cache.py` | `qdata/data/session_cache.py` | 迁移依赖的 fin cache/normalize |
| `analysis_v2/data/provider_registry.py`、`adapter_discovery.py` | `qdata/data/` | 保留发现和注册方式 |
| `analysis_v2/data_download/` 的采集主链 | `qdata/data_download/` | 迁移 fetcher、writer、downloader、plans、normalizers、config |
| `analysis_v2/data_quality/` 的通用部分 | `qdata/data_quality/` | 迁移来源、Schema、Coverage、完整性和一致性检查 |
| `analysis_v2/data/realtime_minute.py` | `qdata/data/` | 作为现有实时采集能力迁移 |
| `analysis_v2/data/event_live.py` | `qdata/data/` | 迁移按需事件获取能力，接口先不变 |
| `analysis_v2/data/news/raw_collector.py` | `qdata/data/news/` | 只迁移原始新闻采集 |

### 3.2 为解除依赖而迁移的 `core` 子集

数据子系统当前直接依赖多个 `analysis_v2.core` 模块。它们不能通过把整个 `analysis_v2` 设为依赖来解决，否则项目并未独立。

| 当前能力 | 新位置 | 处理 |
|---|---|---|
| `core.date_utils` | `qdata/utils/date.py` | 等价迁移日期规范化 |
| `core.field_mapping` | `qdata/normalize/field_mapping.py` | 迁移字段别名和 symbol 规范化 |
| `core.cache.memory` | `qdata/cache/memory.py` | 保留 Router 内存缓存 |
| `core.types` 中数据相关类型 | `qdata/types.py` | 只迁移 AdjustType、FinancialTable 等数据类型 |
| `core.fin_cache`、`core.fin_normalize` | `qdata/compat/` | 先满足 SessionDataSource 兼容，独立后再评估 |
| `core.symbols` 的纯解析和 universe 辅助 | `qdata/reference/symbols.py` | 与策略池定义拆开 |
| `core.config` 的数据路径和凭证 | `qdata/settings.py` | 保留环境变量名，并支持调用方显式注入 |
| `core.utils` 的日期/代理工具 | `qdata/utils/` | 只迁移数据侧实际使用的函数 |

禁止复制整个 `analysis_v2/core`。每迁入一个符号都必须有真实的数据侧 import 证据。

### 3.3 留在 `analysis_v2`

| 当前模块 | 原因 | 迁移后的改法 |
|---|---|---|
| `data/panel_loader.py` | 读取 Factor Cache、计算前向收益、去极值和标准化 | 移到研究/评估领域，底层行情改读 `qdata` |
| `data/etf_pool.py` | 定义策略 ETF 池和行业映射 | 移到 strategy/reference 业务目录 |
| `data/stock_pools.py` | 定义商业、小盘等选股规则 | 留在研究层，通过 `qdata` 查成分股 |
| `data/concept_industry_mapping.py` | 根据交集推导概念与行业关系 | 作为派生研究逻辑保留 |
| `data/news` 中 classifier、entity linking、sentiment、LLM scorer | NLP 和投资信号派生 | 留在 `analysis_v2`，原始新闻由 `qdata` 提供 |
| `data_download/compute_derived_columns.py` | 业务派生字段计算 | 迁入 `analysis_v2/derived_data` |
| `data_download/compute_index_valuation.py` | 指数估值派生 | 迁入 `analysis_v2/derived_data` |
| 因子、信号、评分和回测的数据便利 Loader | 消费数据而非提供底座 | 改为依赖 `qdata` 或兼容门面 |

`concept_loader.py`、`theme_provider.py`、`money_flow.py` 等边界项先按调用关系处理：若独立数据测试需要且不依赖研究模块，迁入 `qdata/compat`；否则暂留 `analysis_v2`，通过接口调用新项目。边界项不阻塞核心数据基础设施迁移。

## 4. 独立项目第一阶段目录

第一阶段目录刻意接近当前结构，以降低迁移风险：

```text
quant-data-platform/
├── pyproject.toml
├── src/qdata/
│   ├── __init__.py
│   ├── settings.py
│   ├── types.py
│   ├── cache/
│   ├── utils/
│   ├── normalize/
│   ├── reference/
│   ├── schemas/
│   ├── store/
│   ├── data/
│   │   ├── contracts/
│   │   ├── *_adapter.py
│   │   ├── abstract_data_source.py
│   │   ├── router.py
│   │   ├── storage.py
│   │   └── ...
│   ├── data_download/
│   ├── data_quality/
│   ├── compat/
│   └── cli/
├── tests/
└── docs/
```

此时允许保留 `data`、`data_download` 这些现有命名。独立运行稳定后，再在项目内部逐步收敛为 `providers`、`ingestion`、`catalog` 等目标模块。避免“迁仓库、改 import、改架构、改行为”四件事同时发生。

## 5. 独立化所必需的技术变更

以下变化不是架构升级，而是代码离开 `analysis_v2` 后能够运行的最低要求。

### 5.1 Import namespace

```text
from analysis_v2.schemas ...       -> from qdata.schemas ...
from analysis_v2.core.store ...    -> from qdata.store ...
from analysis_v2.data ...          -> from qdata.data ...
```

采用机械检查确保 `qdata` 源码内不存在 `analysis_v2` import。

### 5.2 配置注入

当前大量模块直接 import `analysis_v2.core.config` 的全局路径和 Token。迁移后建立 `QDataSettings`：

```python
settings = QDataSettings(
    data_root="/path/to/existing/data_cache",
    tushare_token=None,
)
```

为了等价迁移，默认值继续识别当前环境变量，并允许 `analysis_v2` 显式把现有路径传入。第一阶段不移动任何数据文件。

### 5.3 可选依赖

第三方来源 SDK 改为 extras，但 Adapter 行为不变：

```toml
[project.optional-dependencies]
akshare = ["akshare>=..."]
tushare = ["tushare>=..."]
joinquant = ["jqdatasdk>=..."]
all-sources = [...]
```

缺少某个 SDK 时只使相应 Adapter 不可用，不影响 `qdata` 的 Schema、Store 和本地读取。

### 5.4 CLI composition root

把现有 `analysis-v2 data ...` 中真正的数据命令迁为：

```text
qdata sync ...
qdata audit ...
qdata field ...
qdata source ...
```

`analysis-v2 data ...` 在过渡期只做参数转发，命令名、参数、stdout/stderr 和退出码保持 golden parity。

### 5.5 测试与 fixture

- 数据相关单元测试复制到独立项目并修改 import；
- 网络测试默认标记为 live，不进入普通 CI；
- 当前固定 fixture 一并迁移；
- `analysis_v2` 保留消费方集成测试和兼容 API 测试；
- 两个仓库都禁止通过访问对方源码目录“碰巧能 import”。

## 6. `analysis_v2` 兼容层

第一阶段不要求一次性修改几十个业务包。原路径变为薄 re-export：

```python
# analysis_v2/data/__init__.py
from qdata.data import *  # 过渡期显式导出清单，示意
```

实际实现必须使用明确的 `__all__`，并覆盖：

- 模块级 `get_*` 函数；
- `AbstractDataSource`、`AutoDataSource`、`StorageDataSource`；
- `DataSourceContext`；
- Router 配置与现有异常类型；
- `data_download` 的同步入口；
- Schema 和 Store 的旧 import path。

兼容层只允许出现在 `analysis_v2 -> qdata` 方向。`qdata` 不能为了兼容反向 import `analysis_v2`。

### 6.1 过渡期依赖方式

开发阶段：

```toml
qdata = { path = "../quant-data-platform", editable = true }
```

稳定后使用正常版本依赖并锁定版本：

```toml
qdata = ">=0.1,<0.2"
```

不长期依赖 Git branch 或未发布工作区路径。

## 7. 等价迁移实施步骤

### M0：生成迁移清单和基线

产物：

- 文件清单；
- import dependency graph；
- 公共 API 签名快照；
- Schema/Binding/同步计划快照；
- CLI help 和退出码 golden；
- 当前离线测试结果；
- 典型 Dataset 的输出 fixture/checksum；
- 现有数据路径和环境变量清单。

当前日期参与计划生成导致 golden 漂移的问题先记入基线，不在本步骤改变生产语义；测试中通过注入 clock 固定验证环境。

### M1：创建独立仓库骨架

- 建 `pyproject.toml`、`src/qdata`、CI、lint、typing 和测试目录；
- 使用 `git filter-repo`、subtree 或保留来源 commit manifest 的方式保留迁移历史；
- 只提交空骨架和 import boundary 测试。

### M2：迁移无网络内核

按顺序迁移：

```text
types/utils/settings
-> schemas
-> store
-> normalize/contracts/registry
-> StorageDataSource
```

退出条件：不安装任何远程 SDK 时，Schema、Parquet/DuckDB 和本地读取测试通过。

### M3：迁移 Source 与 Router

逐个来源迁移，不批量一次搬完：

```text
mock
-> tushare
-> akshare
-> eastmoney/efinance/baostock
-> joinquant/ricequant/bigquant/其它商业源
```

每个 Source 通过后才迁下一个。第一阶段保持原优先级、返回形态和错误行为。

### M4：迁移下载、同步和质量

- 迁移 Fetcher、Writer、Downloader、Plans；
- 迁移通用 data_quality；
- 迁移 CLI；
- 使用原数据根目录执行 dry-run 和只读 audit；
- 写测试先写独立临时目录，不碰正式缓存。

### M5：接入 `analysis_v2`

- 添加 `qdata` 依赖；
- 把旧模块改成兼容 re-export；
- 运行 `analysis_v2` 全部 data contract 测试；
- 运行因子、信号、回测的代表性集成测试；
- 对比旧实现和新包的典型返回结果。

### M6：双跑和切换

- Reader 先在 shadow 模式调用新包并比对；
- Writer 使用隔离临时根目录双跑；
- 通过后先切 Reader，再切 Writer；
- 回滚只需切换依赖/配置，不覆盖旧数据；
- 稳定后删除 `analysis_v2` 中的实现副本，只保留兼容层。

## 8. 第一阶段验收标准

### 8.1 独立性

- 在没有 `analysis_v2` 的干净环境可安装、import 和运行；
- `rg "analysis_v2" src/qdata` 无运行时 import；
- `qdata` 的测试不读取 `analysis_v2` 工作区文件；
- `analysis_v2` 依赖方向只有 `analysis_v2 -> qdata`。

### 8.2 功能等价

- 公共数据 API 签名快照一致；
- 107 个现有 Schema 注册结果一致；
- 现有 Source Binding、优先级和同步计划结果一致；
- 固定输入下 Router 来源选择一致；
- 典型表的列、dtype、index、行数和数值一致；
- Store 写入、upsert、分区和读取行为一致；
- CLI 参数、dry-run、stdout/stderr 和退出码一致；
- `analysis_v2` 代表性研究流程无需业务改写即可运行。

### 8.3 数据安全

- 第一阶段默认复用旧数据目录，只读验证不修改文件；
- 写验证只使用新建临时目录；
- 不执行自动迁盘、批量删除或格式升级；
- 新旧 Writer 双跑时不写同一正式目录；
- 所有路径切换都有显式配置和回滚方式。

## 9. 第一阶段交付定义

满足下面条件，才能宣布“迁移完成”：

```text
独立仓库存在
+ qdata 可独立安装
+ 主要现有数据功能在 qdata 中运行
+ qdata 不依赖 analysis_v2
+ analysis_v2 已经通过依赖使用 qdata
+ 新旧功能等价测试通过
+ 正式数据未被迁移过程破坏
```

仅仅复制目录、能 import，或只迁移 AKShare/Tushare 两个 Adapter，都不算完成。

---

# 第二部分：迁移完成后，需要哪些升级和变更

## 10. 先做一次独立项目健康评估

迁移完成后冻结 `qdata 0.1.x` 兼容版本，基于真实代码和运行记录生成：

- API 使用频率：哪些 `get_*` 真正有消费者；
- Dataset 覆盖：哪些表只写不读、只读不写；
- Source 能力矩阵和实际成功率；
- Schema/字段映射重复清单；
- 隐式联网和静默空表清单；
- Parquet 目录、分区和跨路径重复清单；
- 数据质量、运行失败和修复成本排行；
- 慢查询、逐 symbol fan-out 和内存热点；
- PIT/复权/代码格式风险清单。

升级优先级由这些事实决定，而不是先按“平台应有功能”铺开建设。

## 11. 当前技术方案到底需要升级什么

| 编号 | 当前实现 | 需要升级为 | 为什么需要 | 建议阶段 |
|---|---|---|---|---|
| U1 | 3,020 行 `AbstractDataSource` + 大量 `get_*` | 通用 Dataset Query + 少量便利门面 | 新表不再扩大巨型基类；跨语言可表达 | 第二阶段 |
| U2 | Router 同时查缓存、联网、重试、fallback、合并 | Reader、Live Source、Ingestion 三个对象 | 消除隐藏副作用，研究结果可复现 | 第二阶段 P0 |
| U3 | DataFrame/空 DataFrame 表达所有结果 | `DataResult + status + coverage + provenance` | 区分完整空集、缺失、部分成功和失败 | 第二阶段 P0 |
| U4 | 多源按方法优先级失败切换 | Dataset/字段级主源、补全源、校验源策略 | 数据可返回不代表口径可互换 | 第二阶段 P0 |
| U5 | 来源常标成 `akshare` | endpoint/upstream 级 `source_id` | AKShare 背后可能是东方财富、腾讯或新浪 | 第二阶段 P0 |
| U6 | Schema、Data Contract、同步参数有重叠 | DatasetContract、ProviderBinding、IngestionPlan 分离 | 一项事实只有一个所有者 | 第二阶段 P0 |
| U7 | 直接 upsert 到可见 Parquet 分区 | Raw Artifact + staged write + Snapshot Commit | 可重建、可回滚、多分区一致读取 | 第二阶段 P1 |
| U8 | 缓存当前态，没有固定运行快照 | `snapshot_id` 和不可变分区版本 | 同一回测可重复，运行中数据不会漂移 | 第二阶段 P1 |
| U9 | 一个 `date/as_of` 混合多种时间 | event/publish/available/observed/commit 时间 | 防止财务和事件数据未来泄漏 | 第二阶段 P1 |
| U10 | `.SH/.SZ` 字符串规则为主 | instrument master + provider alias + 有效期 | 解决代码复用、多资产和来源代码差异 | 第二阶段 P1 |
| U11 | qfq/hfq 可能由各来源直接返回 | raw OHLCV + 独立 adj_factor + 只读复权视图 | 统一锚点与复权口径 | 第二阶段 P1 |
| U12 | 进程内健康计数和分散日志 | 持久 Run/Task/Source/Quality 台账 | 能回答哪天缺数、为何失败、是否补齐 | 第二阶段 P1 |
| U13 | Python DataFrame 为唯一数据交换 | 内核 Arrow，SDK 转 pandas/polars | 减少拷贝并支持服务/跨语言 | 第三阶段 |
| U14 | 主要是库和 CLI | 可选 REST 控制面 + Arrow 数据面 | 网站、Agent 和非 Python 客户端需要 | 第三阶段，按需求 |
| U15 | 本地 Parquet/DuckDB | StorageBackend；必要时 OSS/S3/Iceberg | 只有并发/规模出现后才升级 | 后续容量阶段 |

这 15 项不是第一阶段的迁移前置条件。U2-U6 是迁移后最优先解决的正确性问题；U13-U15 属于使用场景驱动的能力建设。

## 12. 升级的推荐顺序

### Upgrade A：先让行为可解释

实施 U2-U6：

- 读写对象分离；
- 显式结果状态；
- 来源身份准确；
- 多源策略声明化；
- 三类契约分离。

此阶段仍可使用现有 Parquet，不需要先做 Catalog。

### Upgrade B：再让结果可复现

实施 U7-U12：

- Raw Artifact；
- Snapshot Commit；
- PIT 时间；
- instrument master；
- 统一复权；
- 持久质量台账。

此阶段完成后，`qdata` 才从“独立数据工具包”升级为“可信数据底座”。

### Upgrade C：最后扩展使用方式

按真实需求实施 U13-U15：Arrow、HTTP 服务、对象存储或 Iceberg。没有跨语言、远程调用或多 Writer 需求时，不建设对应组件。

## 13. 新旧接口如何共存

迁移完成时只有兼容 API：

```python
from qdata.data import get_stock_daily, AutoDataSource
```

升级阶段新增稳定 API，但不立刻删除旧接口：

```python
from qdata import DataQuery, open_client

result = open_client().read(
    DataQuery(
        dataset="stock_daily",
        symbols=("000001.SZ",),
        start="2026-01-01",
        end="2026-06-30",
    )
)
```

兼容调用内部逐步委托新 API：

```text
旧 get_stock_daily
-> CompatibilityFacade
-> 新 DataClient
```

每个旧入口只有在消费者清单归零或完成兼容迁移后才废弃。避免新项目刚拆出就迫使整个 `analysis_v2` 同时重构。

## 14. 需要现在确认的只有三项

在开始第一阶段前，只需要确认：

1. 独立仓库名称和位置；
2. 第一阶段是否要求保留现有所有商业 Provider，还是先迁开源 Provider 后补商业 Provider；
3. 新项目在迁移期是否继续直接使用当前 `analysis_v2/data_cache`，还是使用配置指向同一数据根目录。

Catalog、Arrow、HTTP、Iceberg、最终 Query API 都不是现在的阻塞决策。

## 15. 最终结论

“先迁移，再建设”是更稳妥的顺序。第一阶段的成功标准不是架构先进，而是：

> 数据功能真正属于独立项目，`analysis_v2` 真正成为它的调用者，并且现有行为没有因为拆分而失真。

独立以后再用真实测试、使用频率、失败台账和数据质量结果决定 U1-U15 的优先级。这样既能保住当前已经投入的大量实现，也能避免再次出现“新方案设计很完整，但旧系统始终没有迁过去”的情况。
