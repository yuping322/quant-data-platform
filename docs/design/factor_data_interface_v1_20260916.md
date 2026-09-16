# 因子数据接口与输入契约 v1

状态：Proposed
日期：2026-09-16
涉及仓库：`quant-data-platform`、`factor-compute`

## 1. 目标

本规范定义 qdata 数据如何稳定、可复现且无未来数据泄漏地满足因子计算输入。

v1 必须做到：

1. 一个因子只声明逻辑 Data Reference，不知道 Dataset、供应商、文件路径或缓存。
2. 同一 Data Reference 在同一版本下只有一种值语义、单位、复权和时间含义。
3. 所有正式运行固定 Snapshot，并携带输入契约、变换和来源血缘。
4. 历史财务数据逐评价日执行 PIT，不允许以回测结束日版本回填历史。
5. 数据缺口、结构性缺失、停牌和合法空值可区分，不把短表默认为完整结果。
6. 当前 2911 个因子中的输入全部可盘点；无法定义的数据必须显式标为未绑定，不能假装 active。

非目标：

- qdata 不负责因子公式、因子排序、信号、回测和研究股票池。
- factor-compute 不负责联网下载、供应商选择、Canonical 写入和 Snapshot 发布。
- v1 不以 HTTP、Arrow Flight 或多机 Writer 为前提。

## 2. 当前基线

`factor-compute` 当前有 2911 个 active specs：

- 548 个直接或派生输入因子；
- 2363 个 `provider.<factor_name>` identity specs；
- 465/548 只依赖 `daily.*`；
- 474/548 只依赖 `daily.*` 和 `valuation.*`；
- 74/548 至少依赖一个 `fundamental.*`。

当前非 provider 输入共 89 个唯一 Data Reference：

- `daily.*`：8 个；
- `valuation.*`：6 个；
- `fundamental.*`：75 个。

qdata Dataset Contract 对上述字段的同名覆盖为：行情 7/8、估值 6/6、财务 15/75。其余财务项主要是别名、TTM、增长率、每股值、复合口径或尚未定义的占位输入。

真实来源、原始字段、单位换算、官方证据和当前本地实现状态见：[因子输入字段来源映射与验证清单 v1](factor_data_source_mapping_v1_20260916.md)。本文规定接口和语义；来源清单规定每个字段能否被验证和上线。

## 3. 模块职责与依赖方向

```text
factor-compute
├── FactorSpec / FactorCatalog          因子名称、输入声明、公式、warmup
├── InputContractRegistry               Data Reference 的业务语义
├── PanelProvider interface             因子读取 seam
└── adapters/qdata                      qdata 的具体 Adapter，可选依赖
        │
        ▼
quant-data-platform
├── DatasetContractRegistry             Canonical Dataset 语义
├── DataClient / DataQuery / DataResult 固定 Snapshot 的长表读取
├── InstrumentMaster                    代码解析与规范化
├── adjustment transforms               确定性复权
└── historical_asof transform           通用历史 PIT 选择
```

依赖规则：

1. `qdata` 永远不得 import `factor_compute`。
2. `factor_compute` 核心不得强依赖 qdata；`factor_compute.adapters.qdata` 通过 optional extra 提供实现。
3. Input Contract 由因子项目拥有，Dataset Contract 由数据项目拥有。
4. Input Binding 由 `factor-compute` 内的 qdata Adapter 拥有，因为它同时了解两侧契约。
5. qdata 拥有通用 PIT、复权、代码解析和 Coverage 算法；因子 Adapter 拥有 Data Reference、面板化和因子专用派生口径。

## 4. 稳定接口

当前逐字段 `load(reference, start, end, lookback)` 无法携带证券范围、Snapshot、Coverage 和血缘，也会重复读取同一 Dataset。v1 正式接口按一次因子运行批量加载：

```python
@dataclass(frozen=True)
class RunDataContext:
    snapshot_id: str
    instruments: tuple[str, ...]
    start: date
    end: date
    calendar: str = "XSHG_XSHE"
    timezone: str = "Asia/Shanghai"
    knowledge_time_cap: datetime | None = None
    strictness: Literal["strict", "research", "best_effort"] = "strict"


@dataclass(frozen=True)
class PanelRequest:
    references: tuple[str, ...]
    warmup_sessions: Mapping[str, int]
    context: RunDataContext


@dataclass(frozen=True)
class PanelBundle:
    panels: Mapping[str, pd.DataFrame]
    snapshot_id: str
    input_contract_versions: Mapping[str, str]
    coverage: Mapping[str, PanelCoverage]
    provenance: Mapping[str, InputProvenance]
    warnings: tuple[DataWarning, ...] = ()


class PanelProvider(Protocol):
    def load(self, request: PanelRequest) -> PanelBundle: ...
```

约束：

- `strict` 禁止 `snapshot_id="latest"`。
- Provider 必须批量合并相同 Dataset 的读取。
- `PanelBundle` 必须是返回值，不能只靠日志或 `DataFrame.attrs` 传递质量和血缘。
- 当前单字段 `PanelLoader` 保留一个版本周期，仅作为兼容 Adapter。
- 正式因子结果最终应返回 `FactorResult(data, snapshot_id, inputs, provenance, warnings)`；旧 `get_factors()` 可暂时返回 `FactorResult.data`。

## 5. Input Contract

每个 Data Reference 必须在 Registry 中有且只有一条契约：

```python
@dataclass(frozen=True)
class InputContract:
    reference: str
    version: str
    kind: Literal["field", "derived", "materialized_factor"]
    dtype: str
    unit: str | None
    currency: str | None
    frequency: str
    value_semantics: str
    adjustment: Literal["none", "qfq", "hfq", "not_applicable"]
    alignment: Literal["observation", "trading_day_pit"]
    missing_policy: str
    max_staleness_days: int | None
```

Input Binding 在此基础上增加：

```python
@dataclass(frozen=True)
class InputBinding:
    reference: str
    input_contract_version: str
    datasets: tuple[str, ...]
    fields: tuple[str, ...]
    transform_id: str
    transform_version: str
    history_requirement: str | None
    report_type_policy: str | None
```

规则：

- `reference` 是稳定标识，不把 Dataset、供应商或版本编码进字符串。
- 单位、百分数/小数、币种、复权和 PIT 不允许由调用方猜测。
- 一个语义变化不能静默修改现有版本。
- Registry 启动时必须与 qdata Dataset Contract 做字段、dtype、单位和时间语义校验。

## 6. Data Reference 命名空间

v1 保留现有名称，避免机械改动 548 个因子：

| 命名空间 | 含义 | 所有者 |
|---|---|---|
| `daily.*` | A 股日频行情及其确定性派生 | factor-compute |
| `valuation.*` | 日频估值和市值 | factor-compute |
| `fundamental.*` | 财务披露经 PIT 对齐后的字段或派生 | factor-compute |
| `provider.*` | 兼容期的外部预计算因子别名 | 单独治理，禁止作为普通字段 |

新增领域使用 `reference.*`、`event.*`、`macro.*`、`alternative.*` 和 `materialized_factor.*`。禁止新增含供应商品牌的 Data Reference。

`provider.*` 在 v1 标记 deprecated。新预计算因子使用 `materialized_factor.<canonical_name>`，并要求独立生产者契约。

## 7. Panel 规范

每个 Panel 必须满足：

1. 类型为 `pandas.DataFrame`，值为数值 dtype，禁止 object 数字。
2. 行为升序、唯一、归一到交易日期的 `DatetimeIndex`，索引名为 `date`。
3. 列为唯一、稳定排序、交易所限定的规范代码，列名为 `symbol`。
4. 日期索引在计算层使用 timezone-naive 的交易日期；精确 Available Time 在 PIT 层使用 `Asia/Shanghai` aware timestamp。
5. `NaN` 表示值不可用；正负无穷默认转为 invalid，并记录 Coverage。
6. 不允许跨证券填充，不允许为“看起来连续”而补停牌行情。
7. 财务字段的逐日持有不是普通 forward-fill，而是 `trading_day_pit` 对齐，必须携带来源报告期和 Available Time 血缘。
8. 多输入 Panel 在计算前对日期和证券执行显式 outer alignment；因子函数决定 NaN 如何传播，不静默删行或删证券。

## 8. 时间语义

四个时间不得混用：

| 时间 | 回答的问题 |
|---|---|
| Snapshot committed time | 本次运行读取哪一版存储 |
| Business Time | 记录描述哪一天或哪一报告期 |
| Available Time | 研究者最早何时能知道它 |
| Evaluation Time | 因子在哪个交易时点评价 |

历史 PIT 条件：

```text
record.available_time <= evaluation_cutoff(trading_date)
record.available_time <= knowledge_time_cap     # 若设置
```

并在满足条件的修订中按业务键选择最新 Available Time。

禁止做法：以回测结束日作为一次性 `knowledge_time` 查询最新修订，再把结果向历史日期回填。这会把后来重述的数据泄漏到过去。

披露时间只有日期、没有时分秒时采用保守规则：

- 默认在下一交易日开盘起可用；
- 只有来源能证明盘中精确发布时间时，才允许同日进入盘后评价；
- 该策略是 Input Binding 的版本化部分。

qdata 应提供通用 `historical_asof(records, evaluation_times, contract, policy)` 纯变换。Adapter 使用 `all_revisions=True` 读取固定 Snapshot 内所有相关修订，再调用该变换。

## 9. Warmup 与交易日历

`FactorSpec.lookback` 在 v1 统一解释为输出开始日前的 warmup 交易会话数：

```text
requested output = [start, end]
provider input   = [N sessions before start, end]
```

- 交易会话必须来自 Snapshot 内固定的 `trading_calendar`。
- 禁止用自然日简单减 N。
- Adapter 返回 warmup 行，FactorRunner 计算后裁剪到 `[start, end]`。
- 财务 TTM 所需历史报告不等于 warmup sessions，由 Input Binding 的 `history_requirement` 单独声明。
- 后续版本可把全局 lookback 升级为每输入 warmup；v1 允许安全过取，不允许少取。

## 10. 行情和复权规范

qdata Canonical `stock_daily` 永远保存未复权值；因子输入语义固定如下：

| Data Reference | qdata Binding | 因子语义 |
|---|---|---|
| `daily.open` | `stock_daily.open` | qfq 开盘价 |
| `daily.high` | `stock_daily.high` | qfq 最高价 |
| `daily.low` | `stock_daily.low` | qfq 最低价 |
| `daily.close` | `stock_daily.close` | qfq 收盘价 |
| `daily.volume` | `stock_daily.volume` | 原始成交股数，不随价格复权 |
| `daily.amount` | `stock_daily.amount` | 原始成交额，CNY |
| `daily.turnover_rate` | `stock_daily.turnover_rate` | 小数，0.05 表示 5% |
| `daily.returns` | derived from `daily.close` | 简单收益率 `close_t / close_t-1 - 1`，小数 |

规则：

- `daily.close` 不允许因运行参数在 raw/qfq/hfq 间漂移；需要其他口径时新增显式 Data Reference。
- qfq 由同一 Snapshot 的 `adj_factor` 确定，记录算法版本和锚点。
- `daily.returns` 必须从 qfq close 计算，不能误用单位为百分数的 `change_pct`。
- 成交量、成交额和换手率不做价格复权；若未来引入拆股调整量，必须使用新 reference。

注意：当前 [qdata `overlay.py`](../../src/qdata/contracts/overlay.py) 对 `stock_daily.turnover_rate` 的文字标注仍写作 `percent`，而 adapter/normalizer 已按小数处理。该字段在代码契约统一前属于未闭环项，不能标记为 `verified`。

## 11. 估值规范

| Data Reference | qdata Binding | 单位/语义 |
|---|---|---|
| `valuation.market_cap` | `stock_valuation.market_cap` | CNY，总市值 |
| `valuation.circulating_market_cap` | `stock_valuation.circulating_market_cap` | CNY，流通市值 |
| `valuation.pe_ratio` | `stock_valuation.pe_ratio` | 静态 PE ratio |
| `valuation.pb_ratio` | `stock_valuation.pb_ratio` | PB ratio |
| `valuation.ps_ratio` | `stock_valuation.ps_ratio` | PS ratio |
| `valuation.pcf_ratio` | `stock_valuation.pcf_ratio` | PCF ratio |

所有估值输入按交易日输出，并遵守 `pub_date <= evaluation_cutoff`。同日发布时仍适用保守可用时间规则。市值单位固定为 CNY，不允许在 Adapter 内猜测“元/万元”。

## 12. 财务 PIT 规范

所有 `fundamental.*` 均输出 Historical PIT Panel，而不是以报告期为索引的稀疏表。

选择顺序：

1. 读取足够历史范围内的所有修订；
2. 规范化报告类型和合并口径；
3. 对每个评价日排除尚未 Available 的记录；
4. 同一业务键选择当时已知的最新修订；
5. 按字段类型计算单季、TTM、同比、每股或复合口径；
6. 将结果保持到下一次合法披露，但超过 `max_staleness_days` 后置空；
7. 记录每个区段的来源报告期、Available Time 和修订版本。

报告类型优先级固定为：合并报表 > 母公司报表；正式报告 > 快报 > 预告。任何例外必须由单独 reference 表达。

流量字段 TTM：

```text
若当前报告为年报：TTM = CurrentFY
否则：TTM = CurrentYTD + PreviousFY - PreviousSamePeriodYTD
```

禁止把 Q1、H1、9M、FY 四个累计值直接相加。

资产负债表时点字段使用最新合法披露值，不做 TTM。每股字段必须声明分母是期末总股本、期末流通股本还是加权平均股本。

## 13. 财务输入全量目录

状态含义：`direct` 为字段直取；`alias` 为明确改名；`derived` 为确定性派生；`unresolved` 表示定义或源字段不足，上线前必须解决。

| Data Reference | 状态 | v1 Binding 或定义 |
|---|---|---|
| `fundamental.PEG` | alias | `stock_valuation.peg_ratio`；新增小写 canonical alias |
| `fundamental.accounts_payable` | direct | `financial_balance.accounts_payable` |
| `fundamental.accounts_receivable` | direct | `financial_balance.accounts_receivable` |
| `fundamental.adjusted_net_profit` | direct | `financial_income.adjusted_net_profit` |
| `fundamental.administration_expense_ttm` | derived | TTM(`financial_income.admin_expense`) |
| `fundamental.amortization` | unresolved | 当前仅有合并 `depreciation_amortization`，不能无依据拆分 |
| `fundamental.asset_impairment_loss_ttm` | derived | TTM(`financial_income.asset_impairment_loss`) |
| `fundamental.capital_reserve_fund_per_share` | derived | `capital_reserve / total_shares` |
| `fundamental.cash_and_equivalents_per_share` | derived | `cash_equivalents / total_shares` |
| `fundamental.cash_flow_to_price_ratio` | derived | `operating_cf_ttm / market_cap` |
| `fundamental.cashflow_per_share_ttm` | derived | `operating_cf_ttm / total_shares` |
| `fundamental.denominator` | unresolved | 通用占位名，必须由具体业务 reference 替换 |
| `fundamental.depreciation` | unresolved | 当前仅有合并 `depreciation_amortization`，不能无依据拆分 |
| `fundamental.development_expenditure` | unresolved | 当前核心 Dataset 无可靠字段 |
| `fundamental.earnings` | unresolved | 必须明确 net profit/parent、单季/YTD/TTM |
| `fundamental.earnings_quarterly` | unresolved | 必须明确利润口径及单季还原规则 |
| `fundamental.eps` | direct | `financial_income.eps`，基本每股收益 |
| `fundamental.eps_ttm` | derived | `net_profit_parent_ttm / weighted_average_shares`；分母缺失时不得退化猜测 |
| `fundamental.financial_assets` | unresolved | 需增加完整金融资产字段或受治理的聚合定义 |
| `fundamental.financial_expense_ttm` | derived | TTM(`financial_income.financial_expense`) |
| `fundamental.financial_liability` | unresolved | 需增加完整有息金融负债字段或受治理的聚合定义 |
| `fundamental.financing_cash_growth_rate` | derived | YoY(TTM(`financial_cashflow.financing_cf`)) |
| `fundamental.goods_sale_and_service_render_cash_ttm` | derived | TTM(`financial_cashflow.goods_sale_cash`) |
| `fundamental.gross_profit_ttm` | derived | `operating_revenue_ttm - operating_cost_ttm` |
| `fundamental.inc_revenue_yoy` | alias | `finance_indicators.operating_revenue_yoy` |
| `fundamental.inc_total_revenue_yoy` | derived | YoY(`financial_income.total_revenue`) |
| `fundamental.income_tax_expense` | direct | `financial_income.income_tax_expense` |
| `fundamental.interest_carry_current_liability` | unresolved | 需受治理的有息流动负债组成字段 |
| `fundamental.interest_expense` | direct | `financial_income.interest_expense` |
| `fundamental.interest_free_current_liability` | derived | `current_liabilities - interest_carry_current_liability`，依赖前项解决 |
| `fundamental.inventory` | direct | `financial_balance.inventory` |
| `fundamental.market_cap` | alias | `valuation.market_cap`；兼容别名，禁止复制公式 |
| `fundamental.net_asset_growth_rate` | derived | YoY(`financial_balance.equity_parent`) |
| `fundamental.net_asset_per_share` | derived | `equity_parent / total_shares` |
| `fundamental.net_assets_per_share` | alias | `fundamental.net_asset_per_share` |
| `fundamental.net_debt` | derived | `short_term_loan + long_term_debt + bonds_payable - cash_equivalents` |
| `fundamental.net_finance_cash_flow_ttm` | derived | TTM(`financial_cashflow.financing_cf`) |
| `fundamental.net_interest_expense` | derived | TTM(`interest_expense - interest_income`) |
| `fundamental.net_invest_cash_flow_ttm` | derived | TTM(`financial_cashflow.investing_cf`) |
| `fundamental.net_operate_cash_flow_per_share` | derived | `operating_cf_ttm / total_shares` |
| `fundamental.net_operate_cash_flow_ttm` | derived | TTM(`financial_cashflow.operating_cf`) |
| `fundamental.net_operate_cashflow_growth_rate` | derived | YoY(`operating_cf_ttm`) |
| `fundamental.net_profit` | direct | `financial_income.net_profit`，当前报告累计值 |
| `fundamental.net_profit_margin_pct` | derived | `net_profit_ttm / operating_revenue_ttm * 100` |
| `fundamental.net_profit_ttm` | derived | TTM(`financial_income.net_profit`) |
| `fundamental.net_working_capital` | derived | `current_assets - current_liabilities` |
| `fundamental.non_operating_net_profit_ttm` | derived | TTM(`non_operating_income - non_operating_expense`) |
| `fundamental.non_recurring_gain_loss` | derived | `net_profit_parent - adjusted_net_profit`，需确认两字段同口径 |
| `fundamental.np_parent_company_owners_ttm` | derived | TTM(`financial_income.net_profit_parent`) |
| `fundamental.numerator` | unresolved | 通用占位名，必须由具体业务 reference 替换 |
| `fundamental.operate_net_income` | direct | `financial_income.operate_net_income` |
| `fundamental.operating_assets` | unresolved | 必须先冻结 operating assets 组成定义 |
| `fundamental.operating_cash_flow` | alias | `financial_cashflow.operating_cf`，当前报告累计值 |
| `fundamental.operating_cost` | direct | `financial_income.operating_cost`，当前报告累计值 |
| `fundamental.operating_cost_ttm` | derived | TTM(`financial_income.operating_cost`) |
| `fundamental.operating_liability` | unresolved | 必须先冻结 operating liabilities 组成定义 |
| `fundamental.operating_profit` | direct | `financial_income.operating_profit`，当前报告累计值 |
| `fundamental.operating_profit_per_share` | derived | `operating_profit / total_shares` |
| `fundamental.operating_profit_per_share_ttm` | derived | `operating_profit_ttm / total_shares` |
| `fundamental.operating_profit_ttm` | derived | TTM(`financial_income.operating_profit`) |
| `fundamental.operating_revenue_per_share` | derived | `operating_revenue / total_shares` |
| `fundamental.operating_revenue_per_share_ttm` | derived | `operating_revenue_ttm / total_shares` |
| `fundamental.operating_revenue_ttm` | derived | TTM(`financial_income.operating_revenue`) |
| `fundamental.pb_ratio` | alias | `valuation.pb_ratio` |
| `fundamental.retained_earnings` | alias | `financial_balance.undistributed_profit` |
| `fundamental.retained_earnings_per_share` | derived | `undistributed_profit / total_shares` |
| `fundamental.revenue` | alias | `financial_income.operating_revenue`，当前报告累计值 |
| `fundamental.sale_expense_ttm` | derived | TTM(`financial_income.sale_expense`) |
| `fundamental.surplus_reserve_fund_per_share` | derived | `surplus_reserve / total_shares` |
| `fundamental.total_assets` | direct | `financial_balance.total_assets` |
| `fundamental.total_operating_cost_per_share` | derived | `total_operating_cost / total_shares` |
| `fundamental.total_operating_revenue_ttm` | derived | TTM(`financial_income.total_operating_revenue`) |
| `fundamental.total_profit_growth_rate` | derived | YoY(TTM(`financial_income.total_profit`)) |
| `fundamental.total_profit_ttm` | derived | TTM(`financial_income.total_profit`) |
| `fundamental.value_change_profit_ttm` | derived | TTM(`financial_income.fair_value_change_income`) |

目录中的公式是 v1 候选规范。所有 `unresolved` 项在获得来源字段、业务定义和差分基线前必须保持 unavailable，不得返回全 NaN 面板冒充成功。

## 14. Materialized Factor 规范

`provider.<name>` 当前有 2363 个，其计算函数只是 identity。这些不是普通数据字段。

v1 规则：

1. `provider.<name>` 仅作兼容 alias，canonical reference 为 `materialized_factor.<name>`。
2. 每项必须声明 producer、producer version、formula/input version、Available Time、频率、单位、覆盖范围和差分 fixture。
3. 可存入 qdata 的派生 Dataset，但必须使用独立 Dataset Contract 和受控 Writer；不能伪装成 `stock_daily` 或财务字段。
4. Factor Catalog 的 active 状态必须以运行时 capability 为准。没有已注册 Binding 的 materialized factor 为 `unavailable`，不能仅因名字存在就 active。
5. 新闻、宏观、事件或专用模型原始数据可以由 qdata 管理；研究打分和因子生产仍由相应研究模块负责。

## 15. 缺失、Coverage 与严格级别

Panel Coverage 至少区分：

| 状态 | 含义 | strict 行为 |
|---|---|---|
| `STRUCTURAL_ABSENCE` | 未上市、已退市、尚无报告 | 保留 NaN，不报数据故障 |
| `NO_TRADE` | 合法停牌或市场休市 | 保留 NaN |
| `VALID_NULL` | 来源明确给出空值 | 按 Input Contract 处理 |
| `DATA_GAP` | 应有分区/证券/字段但缺失 | 失败 |
| `STALE` | 最近合法值超过陈旧阈值 | 失败或按契约降级 |
| `INVALID` | dtype、单位、重复、无穷或不变量错误 | 失败 |

严格级别：

- `strict`：任何 DATA_GAP、STALE、INVALID、未验证 Coverage 或未绑定 reference 均失败。
- `research`：DATA_GAP/STALE 返回 PARTIAL 并记录 warning；INVALID 和 PIT 违规仍失败。
- `best_effort`：只用于交互探索，仍禁止 PIT 违规和契约不匹配。

## 16. 错误模型

以下为确定性编程或契约错误，必须抛类型化异常：

- `UnknownReferenceError`
- `UnboundReferenceError`
- `InputContractMismatchError`
- `DatasetContractMismatchError`
- `AmbiguousInstrumentError`
- `DuplicateObservationError`
- `UnsupportedAdjustmentError`
- `PointInTimeViolationError`
- `InvalidPanelError`
- `TransformError`

数据状态通过 Panel Coverage 表达；`strict` 再把不允许的状态提升为 `IncompletePanelError`。禁止捕获所有异常后返回空 DataFrame。

## 17. 血缘、缓存与复现

每个 Panel 的 provenance 至少记录：

- Snapshot ID；
- Dataset Contract 版本；
- Input Contract 和 Input Binding 版本；
- Dataset 分区版本和 source IDs；
- transform ID/version；
- qfq/hfq 算法版本和锚点；
- PIT policy/version；
- calendar/version；
- instruments universe hash；
- 实际读取范围和输出范围。

Panel Cache Key 必须包含上述会改变值的要素。禁止只用 `reference + start + end`，也禁止跨 Snapshot 复用缓存。

因子结果还必须记录 FactorSpec 版本、quant-core 版本和所有输入 fingerprint。

## 18. 版本与兼容规则

Input Contract 使用 SemVer：

- major：公式、单位、复权、Available Time、PIT、报告口径或分母改变；
- minor：新增兼容 alias、增加可选血缘字段或不改变数值的能力；
- patch：文档修正和等价实现修复。

同一 reference 的 major 版本不能覆盖历史缓存。修正公式可采用新 major 或新 reference；选择由兼容成本决定，但必须能同时重放旧结果。

迁移期 alias 只影响查找，不改变 provenance 中的 canonical reference。

## 19. 执行流程

一次因子运行必须按以下顺序：

1. Factor Catalog 解析名称和 aliases。
2. 汇总全部 Input Requirements 和每项最大 warmup。
3. Input Contract Registry 解析 canonical references。
4. QData Adapter 校验 Bindings 与 qdata Dataset Contracts。
5. 固定 Snapshot、交易日历和证券代码。
6. 按 Dataset 合并查询并读取所需历史。
7. 执行复权、历史 PIT 和版本化派生。
8. 面板化并验证 dtype、轴、重复、Coverage 和陈旧度。
9. FactorRunner 只接收 PanelBundle 中的数值 Panel。
10. 计算后裁剪输出日期和证券，生成 FactorResult 与完整 provenance。

## 20. CI 与验收门

合并前必须通过：

1. Catalog 中每个 active 非 materialized factor 的 reference 均存在 Input Contract。
2. 每个 active reference 恰好有一个可用 Binding。
3. Binding 引用的 Dataset/field 存在，dtype、单位、币种和时间语义兼容。
4. `provider.*`/`materialized_factor.*` 没有 capability 时不得 active。
5. Panel shape、排序、重复、dtype 和 symbol 规范测试。
6. 交易日 warmup 测试，覆盖周末、节假日、停牌和 504 日窗口。
7. 复权测试，覆盖除权日前后、不同查询窗口和固定 Snapshot 重放。
8. PIT 反例测试：迟报、重述、同日盘后披露、报告缺失和多报告类型。
9. TTM 测试，证明未把累计季度直接相加。
10. Coverage 测试，区分空集、部分数据、合法停牌和真实缺口。
11. 端到端测试：qdata 长表 -> PanelBundle -> factor result。
12. 与冻结 `analysis_v2` 输出的数值差分，记录容差和已批准差异。

## 21. 分阶段交付

### Phase 0：冻结规范

- 落地 InputContract/InputBinding schema；
- 生成 89 个 reference 的机器可读 Registry；
- 将本目录中的 unresolved 项建为显式 blocker；
- Catalog active 状态改为 capability-aware。

### Phase 1：行情闭环

- 批量 PanelProvider；
- `daily.*` 8 项；
- qfq、交易日 warmup、returns、Coverage 和 provenance；
- 解锁 465 个 daily-only 因子。

### Phase 2：估值闭环

- `valuation.*` 6 项；
- 历史 Available Time 校验；
- 行情与估值合计覆盖 474 个非 provider 因子。

### Phase 3：财务原始字段与历史 PIT

- qdata `historical_asof`；
- direct/alias 财务字段；
- 报告类型、修订和 date-only publication policy。

### Phase 4：财务派生

- TTM、同比、每股、复合口径；
- 为 unresolved 项补 Dataset 字段或删除模糊 reference；
- 全量差分和防未来函数验收。

### Phase 5：Materialized Factor

- 建立生产者契约和 capability registry；
- 分批迁移 2363 个 `provider.*`；
- 未迁移项保持 unavailable，不阻塞纯计算因子上线。

## 22. v1 完成定义

只有同时满足以下条件，才可称“数据接口已与因子规范对齐”：

1. 89 个非 provider references 全部处于 bound 或明确 rejected，不存在模糊占位输入。
2. 548 个纯计算因子的 active 状态与真实数据 capability 一致。
3. 所有因子运行固定 Snapshot，并可由 FactorResult 完整重放。
4. 行情复权、财务历史 PIT、Coverage 和 provenance 均有端到端反例测试。
5. `latest`、全异常转空表、回测结束日财务回填和静默字段猜测在 strict 模式下均不可发生。
6. 2363 个 materialized factors 独立统计迁移率，不再虚增基础数据接口完成度。
