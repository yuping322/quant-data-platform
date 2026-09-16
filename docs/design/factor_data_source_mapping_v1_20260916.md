# 因子输入字段来源映射与验证清单 v1

状态：Proposed / Evidence-backed draft
日期：2026-09-16
适用项目：`quant-data-platform`、`factor-compute`
对应架构方案：[因子数据接口与输入契约 v1](factor_data_interface_v1_20260916.md)

## 1. 目的和结论

本文把 `factor-compute` 当前 89 个非 `provider.*` Data Reference 逐项落到：

1. qdata Canonical Dataset 和字段；
2. AkShare/Tushare 的实际接口和原始字段；
3. 单位、复权、报告期和 Available Time 变换；
4. 本地 adapter 的实现位置；
5. 能否立即作为严格模式输入的验证状态。

这不是“供应商字段名字相似即可”的映射表。一个映射只有同时满足“官方接口存在、原始字段语义明确、本地转换可复现、单位和时间口径有测试”才可以标为 `verified`。

当前结论：

| 范围 | 数量 | 当前判断 |
|---|---:|---|
| `daily.*` | 8 | 来源接口可确定；换手率和存储层口径需要统一 |
| `valuation.*` | 6 | Tushare `daily_basic` / AkShare `stock_value_em` 可确定；部分字段是派生或别名 |
| `fundamental.*` | 75 | 直接字段、别名和派生路径可盘点；13 个占位定义不能上线 |
| 合计 | 89 | 可以形成完整 Registry，但不能把当前 89 项全部标成可用 |

## 2. 证据等级

| 状态 | 定义 | strict 模式 |
|---|---|---|
| `verified` | 官方文档确认接口/字段；本地 adapter 有明确映射；单位、时间和样例测试通过 | 可用 |
| `source_verified` | 官方接口和字段已确认，但本地 adapter 或 Canonical 还没有闭环 | 不可用 |
| `local_verified` | 本地代码有实现，但缺少官方字段/单位证据或接口已发生口径不一致 | 不可用 |
| `derived_pending` | 输入源可落地，公式已经提出，但尚未通过差分和 PIT 测试 | 不可用 |
| `unresolved` | 业务定义、分母、原始字段或时间语义不足 | 不可用 |
| `rejected` | 明确不接受该映射，例如把财务占位名猜成某个字段 | 不可用 |

“有接口”不等于“已绑定”。Registry 必须保存状态和证据链接；缺证据的字段不能因为返回了 DataFrame 就变成 active。

## 3. 官方来源索引

### 3.1 Tushare Pro

| source_id | 接口 | 官方证据 | 关键事实 |
|---|---|---|---|
| `tushare.daily` | 历史日线 | [历史日线](https://tushare.pro/document/1?doc_id=27) | 不复权；`vol` 单位为手；`amount` 单位为千元；`pct_chg` 为百分数点 |
| `tushare.pro_bar` | 复权行情 | [Tushare 数据接口权限/目录](https://tushare.pro/document/1?doc_id=108) | 用于验证 qfq/hfq，不作为 Canonical 原始日线 |
| `tushare.daily_basic` | 每日指标 | [每日指标](https://tushare.pro/document/2?doc_id=32) | `pe`、`pe_ttm`、`pb`、`ps`、`ps_ttm`、市值、换手率、股本等；市值为万元，股本为万股，换手率为百分数点 |
| `tushare.adj_factor` | 复权因子 | [复权因子](https://tushare.pro/document/2?doc_id=28) | Tushare 自产；输出 `ts_code`、`trade_date`、`adj_factor` |
| `tushare.income` | 利润表 | [利润表](https://tushare.pro/document/2?doc_id=33) | 同时有公告日、实际公告日、报告期、报表类型；金额字段为报表金额 |
| `tushare.balancesheet` | 资产负债表 | [资产负债表](https://tushare.pro/document/2?doc_id=36) | 时点字段；必须保留公告日、报告期和 `report_type` |
| `tushare.cashflow` | 现金流量表 | [现金流量表](https://tushare.pro/document/2?doc_id=44) | 现金流累计口径；`n_cashflow_act` 为经营活动现金流净额；支持报表类型 |
| `tushare.fina_indicator` | 财务指标 | [财务指标数据](https://tushare.pro/document/2?doc_id=79) | 每次最多 100 条；含 ROE、ROA、毛利率、净利率、周转率、每股指标等 |
| `tushare.trade_cal` | 交易日历 | [交易日历](https://tushare.pro/document/2?doc_id=26) | 输出 `cal_date`、`is_open`、`pretrade_date`；支持 SSE/SZSE 等交易所 |

Tushare 的权限和频次不是实现细节，而是数据能力的一部分。财务三表、财务指标、估值和复权因子的最低积分及频次须在部署配置中显式登记，参考 [权限说明](https://tushare.pro/document/1?doc_id=108)。

### 3.2 AkShare

| source_id | 接口 | 官方证据 | 关键事实 |
|---|---|---|---|
| `akshare.eastmoney.stock_zh_a_hist` | 东方财富 A 股历史日线 | [AKShare 股票文档](https://akshare.akfamily.xyz/data/stock/stock.html#id28) | `adjust=""` 不复权；成交量为手；成交额为元；振幅、涨跌幅、换手率为百分数点 |
| `akshare.eastmoney.stock_value_em` | 东方财富个股估值 | [个股估值](https://akshare.akfamily.xyz/data/stock/stock.html#id311) | 单次返回一个代码全部历史；市值为元、股本为股；含 PE/PB/PEG/PCF/PS |
| `akshare.eastmoney.stock_profit_sheet_by_report_em` | 东方财富利润表 | [利润表-按报告期](https://akshare.akfamily.xyz/data/stock/stock.html#id209) | 单代码、按报告期；官方文档列出 203 项 |
| `akshare.eastmoney.stock_balance_sheet_by_report_em` | 东方财富资产负债表 | [资产负债表-按报告期](https://akshare.akfamily.xyz/data/stock/stock.html#id207) | 单代码、按报告期；官方文档列出 319 项 |
| `akshare.eastmoney.stock_cash_flow_sheet_by_report_em` | 东方财富现金流量表 | [现金流量表-按报告期](https://akshare.akfamily.xyz/data/stock/stock.html#id212) | 单代码、按报告期；官方文档列出 252 项 |
| `akshare.eastmoney.stock_financial_analysis_indicator_em` | 东方财富主要财务指标 | [主要指标-东方财富](https://akshare.akfamily.xyz/data/stock/stock.html#id227) | 支持“按报告期/按单季度”；含 EPS、BPS、收入、利润、ROE/ROA、周转率等 |
| `akshare.sina.stock_financial_analysis_indicator` | 新浪财务指标 | [财务指标](https://akshare.akfamily.xyz/data/stock/stock.html#id228) | 以 `symbol` 和 `start_year` 获取历史指标；作为受控备用源 |
| `akshare.sina.tool_trade_date_hist_sina` | 新浪交易日历 | [AKShare 股票文档](https://akshare.akfamily.xyz/data/stock/stock.html) | 仅作为交易日历校验源，不能替换 Tushare 主日历而不留 provenance |

AkShare 是 SDK；上表的 upstream 是东方财富或新浪。`provider_family=akshare` 不能被误读为数据的最终发布方。

## 4. Source Binding 记录规范

每个 Dataset 的 source binding 至少保存以下字段：

```text
source_id
provider_family
upstream
endpoint
dataset
role                 authoritative | supplement | verification | fallback
request_shape        参数名、日期格式、symbol 格式、分页或单代码限制
raw_fields           原始字段名
standard_fields      Canonical 字段名
converter            单位、名称、时间和复权变换
business_time        date 或 report_date
available_time       pub_date/ann_date/f_ann_date 或明确的保守策略
report_type_policy   报表类型筛选
capability           权限、频次、历史范围、单次返回限制
fixture               固定代码、日期、预期列和数值容差
evidence_url          官方接口文档
implementation_ref    本地 adapter/normalizer 行号
status
```

当前 qdata 的 core registry 已登记主绑定：`stock_daily -> tushare.daily`、`stock_valuation -> tushare.daily_basic`、`adj_factor -> tushare.adj_factor`、三大报表 -> Tushare 三表、`trading_calendar -> tushare.trade_cal`；AkShare 东方财富日线和新浪日历是补充/校验绑定，见 [provider registry](../../src/qdata/providers/registry.py)。

## 5. Canonical Dataset 到真实接口

### 5.1 `stock_daily`

Canonical 原始日线必须是不复权数据。qdata 的 qfq/hfq 是读取视图或确定性变换，不是把不同供应商的已复权列混进原始表。

| Canonical 字段 | Tushare `daily` | AkShare `stock_zh_a_hist(adjust="")` | qdata 统一值 | 变换/验证 |
|---|---|---|---|---|
| `symbol` | `ts_code` | `股票代码` | `000001.SZ` 等 | 统一市场后缀；禁止只用裸代码 |
| `date` | `trade_date` | `日期` | 交易日 | `YYYYMMDD`/日期解析；升序、唯一 |
| `open` | `open` | `开盘` | CNY/股，不复权 | 价格不缩放；qfq 另算 |
| `high` | `high` | `最高` | CNY/股，不复权 | 同上 |
| `low` | `low` | `最低` | CNY/股，不复权 | 同上 |
| `close` | `close` | `收盘` | CNY/股，不复权 | 同上 |
| `pre_close` | `pre_close` | `前收` | CNY/股，不复权 | 缺失时只能按明确 normalizer 规则处理 |
| `change` | `change` | `涨跌额` | CNY/股 | 不重算时保留原始语义；重算须记录 transform |
| `change_pct` | `pct_chg`，百分数点 | `涨跌幅`，百分数点 | 百分数点；5.0 表示 5% | 不能当作小数收益率；qdata store normalizer 会按百分数点计算/校验 |
| `amplitude` | 可由 OHLC 计算 | `振幅`，百分数点 | 百分数点 | `(high-low)/pre_close*100`，保留公式版本 |
| `volume` | `vol`，手 | `成交量`，手 | 股 | `*100`；验证非负和整数倍关系 |
| `amount` | `amount`，千元 | `成交额`，元 | CNY | Tushare `*1000`；AkShare不缩放 |
| `turnover_rate` | daily 无此字段 | `换手率`，百分数点 | **目标应为小数**；0.05 表示 5% | `AkShare /100`；Tushare daily_basic `/100`；必须统一后再写入 |
| `adjust` | 不适用 | `""` | `none` | Canonical 只写 `none`；qfq/hfq 视图写入需单独 provenance |

官方证据确认了两个容易出错的单位：Tushare `daily.vol` 是手、`amount` 是千元；AkShare 日线的成交量是手、成交额是元。因此 `volume` 的统一单位是股，`amount` 的统一单位是 CNY。

本地实现位置：Tushare [get_stock_daily](../../src/qdata/data/tushare_adapter.py)；AkShare [East Money 日线路径](../../src/qdata/data/akshare_adapter.py)；通用单位说明 [normalize.py](../../src/qdata/data/normalize.py)。

**当前阻断项：** [overlay.py](../../src/qdata/contracts/overlay.py) 把 `stock_daily.turnover_rate` 描述为 `percent`，而 [normalize.py](../../src/qdata/data/normalize.py) 和多个 adapter 实际按小数处理。v1 因子输入采用小数，但在代码契约统一前，状态只能是 `local_verified`，不能是 `verified`。

### 5.2 qfq/hfq 与 `adj_factor`

| 项目 | 规定 |
|---|---|
| 原始数据 | `stock_daily` 以 `adjust=none` 保存 |
| 因子默认价 | `daily.open/high/low/close` 为 qfq 视图 |
| 因子成交量 | 原始成交股数，不做价格复权 |
| qfq 来源 | qdata `adj_factor`；Tushare `pro_bar(adj="qfq")` 只用于差分验证 |
| qfq 公式 | `price_t * adj_factor_t / adj_factor_anchor`；anchor 和窗口必须进入 provenance |
| hfq 公式 | `price_t * adj_factor_t`，除非另有来源定义 |
| 收益率 | 从 qfq `close` 计算 `close_t/close_t-1 - 1`，输出小数 |

Tushare 官方说明 `adj_factor` 是 Tushare 自产的复权因子，且支持按股票/日期取数。qdata 的 `get_stock_daily` 当前会尝试 `pro_bar`，失败后用 `daily + adj_factor`；正式 Canonical 写入路径应把“不复权入库”和“复权读取”分开，避免窗口变化导致价格口径变化。

### 5.3 `stock_valuation`

| Canonical 字段 | Tushare `daily_basic` | AkShare `stock_value_em` | 单位/变换 |
|---|---|---|---|
| `date` | `trade_date` | `数据日期` | 交易日 |
| `pub_date` | daily_basic 同日可观测；若无法证明时刻，按下一交易日保守可用 | 同上 | 必须进入 PIT 策略 |
| `pe_ratio` | `pe` | `PE(静)` | ratio；亏损通常为空 |
| `pe_ttm` | `pe_ttm` | `PE(TTM)` | ratio |
| `pb_ratio` | `pb` | `市净率` | ratio |
| `ps_ratio` | `ps_ttm` | `市销率` | ratio；需固定 TTM/静态口径 |
| `pcf_ratio` | daily_basic 没有可靠 `pcf_ttm` 输入 | `市现率` | ratio；优先保留来源值，否则由现金流 TTM/市值派生 |
| `peg_ratio` | daily_basic 无 PEG | `PEG值` | ratio；AkShare 专属来源或受治理派生 |
| `market_cap` | `total_mv`，万元 | `总市值`，元 | Tushare `*10000`；AkShare不缩放 |
| `circulating_market_cap` | `circ_mv`，万元 | `流通市值`，元 | Tushare `*10000`；AkShare不缩放 |
| `total_shares` | `total_share`，万股 | `总股本`，股 | Tushare `*10000`；AkShare不缩放 |
| `circulating_shares` | `float_share`，万股 | `流通股本` | Tushare `*10000`；必须确认 AkShare 股本单位 |
| `dv_ratio` | `dv_ratio`，% | 估值接口未作为主映射字段 | 保留百分数点；不与小数收益率混用 |
| `dv_ttm` | `dv_ttm`，% | 估值接口未作为主映射字段 | 保留百分数点 |
| `turnover_ratio` | `turnover_rate`，% | 日线 `换手率`，% | 目标字段需先确定 percent-point 或 decimal；不可静默混合 |

Tushare 的官方字段表明确给出 `pe`/`pe_ttm`/`pb`/`ps`/`ps_ttm` 以及总市值、流通市值和股本的单位。AkShare 官方文档明确给出 `stock_value_em` 的 PEG、PCF、市值和股本字段。当前 qdata Tushare [get_valuation](../../src/qdata/data/tushare_adapter.py) 已进行市值 `万元 -> 元` 转换；AkShare [get_valuation](../../src/qdata/data/akshare_adapter.py) 直接使用元字段。

### 5.4 财务三表

三表 Canonical 记录必须保留：`symbol`、`report_date`、`pub_date`、`report_type`、原始来源和 revision。只保留 `report_date` 会丢失 PIT 所需的可用时间。

#### `financial_income`

| Canonical 字段 | Tushare `income` | AkShare `stock_profit_sheet_by_report_em` | 备注 |
|---|---|---|---|
| `report_date` | `end_date` | `REPORT_DATE` | 报告期末 |
| `pub_date` | `ann_date`；同时保留 `f_ann_date` | `NOTICE_DATE` | date-only 时默认下一交易日可用 |
| `report_type` | `report_type` | `REPORT_TYPE` | 默认合并报表；调整前后必须保留 |
| `total_revenue` | `total_revenue` | `TOTAL_OPERATE_INCOME` | CNY |
| `operating_revenue` | `revenue` | `OPERATE_INCOME` | CNY |
| `total_operating_cost` | `total_cogs` | `TOTAL_OPERATE_COST` | CNY |
| `operating_cost` | `oper_cost` | `OPERATE_COST` | CNY |
| `operating_profit` | `operate_profit` | `OPERATE_PROFIT` | CNY |
| `total_profit` | `total_profit` | `TOTAL_PROFIT` | CNY |
| `income_tax_expense` | `income_tax` | `INCOME_TAX` | CNY |
| `net_profit` | `n_income` | `NETPROFIT` | CNY |
| `net_profit_parent` | `n_income_attr_p` | `PARENT_NETPROFIT` | CNY |
| `adjusted_net_profit` | `net_after_nr_lp_correct` | `DEDUCT_PARENT_NETPROFIT` | 需确认同一报告口径 |
| `sale_expense` | `sell_exp` | `SALE_EXPENSE` | CNY |
| `admin_expense` | `admin_exp` | `MANAGE_EXPENSE` | CNY |
| `financial_expense` | `fin_exp` | `FINANCE_EXPENSE` | CNY |
| `research_expense` | `rd_exp` | `RESEARCH_EXPENSE` | CNY；缺失不以 0 填充 |
| `invest_income` | `invest_income` | `INVEST_INCOME` | CNY |
| `eps` | `basic_eps` | `BASIC_EPS` | CNY/股 |
| `diluted_eps` | `diluted_eps` | `DILUTED_EPS` | CNY/股 |
| `asset_impairment_loss` | 以当前接口字段集和 fixture 确认 | `ASSET_IMPAIRMENT_LOSS` | 不能把合计减值当成折旧 |
| `interest_expense` | 以当前接口字段集和 fixture 确认 | `INTEREST_EXPENSE` | 不足时 unavailable |
| `interest_income` | 以当前接口字段集和 fixture 确认 | `INTEREST_INCOME` | 不足时 unavailable |
| `non_operating_income` | 以当前接口字段集和 fixture 确认 | `NONBUSINESS_INCOME` | 需固定非经营口径 |
| `non_operating_expense` | 以当前接口字段集和 fixture 确认 | `NONBUSINESS_EXPENSE` | 需固定非经营口径 |
| `fair_value_change_income` | 以当前接口字段集和 fixture 确认 | `FAIRVALUE_CHANGE_INCOME` | 不可用时不猜 |
| `operate_net_income` | 以当前接口字段集和 fixture 确认 | `经营活动净收益`对应列 | 当前 qdata schema 有字段，但来源绑定仍需验证 |

#### `financial_balance`

| Canonical 字段 | Tushare `balancesheet` | AkShare `stock_balance_sheet_by_report_em` | 单位 |
|---|---|---|---|
| `report_date` / `pub_date` / `report_type` | `end_date` / `ann_date`、`f_ann_date` / `report_type` | `REPORT_DATE` / `NOTICE_DATE` / `REPORT_TYPE` | 时间字段原样保留 |
| `total_assets` | `total_assets` | `TOTAL_ASSETS` | CNY |
| `current_assets` | `total_cur_assets` | `CURRENT_ASSET_BALANCE` 或同义列 | CNY；实际列名需 fixture |
| `total_current_assets` | `total_cur_assets` | `TOTAL_CURRENT_ASSETS` | CNY |
| `total_non_current_assets` | `total_nca` | `TOTAL_NONCURRENT_ASSETS` | CNY |
| `total_liabilities` | `total_liab` | `TOTAL_LIABILITIES` | CNY |
| `current_liabilities` | `total_cur_liab` | `CURRENT_LIABILITY`/同义列 | CNY；实际列名需 fixture |
| `total_current_liabilities` | `total_cur_liab` | `TOTAL_CURRENT_LIAB` 或 `TOTAL_CURRENT_LIABILITIES` | CNY |
| `total_non_current_liabilities` | `total_ncl` | `TOTAL_NONCURRENT_LIAB` | CNY |
| `total_equity` | `total_hldr_eqy_inc_min_int` | `TOTAL_EQUITY` | CNY |
| `equity_parent` | `total_hldr_eqy_exc_min_int` | `TOTAL_PARENT_EQUITY` 或 `PARENT_EQUITY_BALANCE` | CNY |
| `cash_equivalents` | `money_cap` | `MONETARYFUNDS` | CNY |
| `accounts_receivable` | `accounts_receiv` | `ACCOUNTS_RECE` | CNY |
| `accounts_payable` | `acct_payable` | `ACCOUNTS_PAYABLE` | CNY |
| `inventory` | `inventories` | `INVENTORY` | CNY |
| `fixed_assets` | `fix_assets` | `FIXED_ASSET` | CNY |
| `construction_in_progress` | `cip` | `CIP` | CNY |
| `intangible_assets` | `intan_assets` | `INTANGIBLE_ASSET` | CNY |
| `short_term_loan` | 以当前接口字段集和 fixture 确认 | `SHORT_LOAN` | CNY |
| `long_term_debt` | 以当前接口字段集和 fixture 确认 | `LONG_LOAN` | CNY |
| `bonds_payable` | `bonds_payable` | `BOND_PAYABLE` | CNY |
| `total_shares` | `total_share` | `SHARE_CAPITAL` | Tushare/AKShare实际单位必须在 normalizer 统一为股 |
| `capital_reserve` | `cap_rese` | `CAPITAL_RESERVE` | CNY |
| `surplus_reserve` | `surplus_rese` | `SURPLUS_RESERVE` | CNY |
| `undistributed_profit` | `undistr_porfit` | `UNASSIGN_RPOFIT` | CNY |

Tushare 的三表接口官方参数均包含公告日、报告期和报表类型；因此财务字段不能只按“季度日期”写入。AkShare 官方三表接口明确按报告期返回，但字段数量较大，实际采集必须冻结列清单和 fixture，不能依赖列顺序。

#### `financial_cashflow`

| Canonical 字段 | Tushare `cashflow` | AkShare `stock_cash_flow_sheet_by_report_em` | 单位 |
|---|---|---|---|
| `report_date` / `pub_date` / `report_type` | `end_date` / `ann_date`、`f_ann_date` / `report_type` | `REPORT_DATE` / `NOTICE_DATE` / `REPORT_TYPE` | 时间字段原样保留 |
| `operating_cf` | `n_cashflow_act` | `NETCASH_OPERATE` | CNY，累计口径 |
| `goods_service_cash` | `c_fr_sale_sg` | `SALES_SERVICES` | CNY |
| `investing_cf` | `n_cashflow_inv_act` | `NETCASH_INVEST` | CNY，累计口径 |
| `financing_cf` | `n_cash_flows_fnc_act` | `NETCASH_FINANCE` | CNY，累计口径 |
| `net_increase_cash` | `n_incr_cash_cash_equ` | `CCE_ADD` | CNY |
| `employee_cash` | `c_paid_to_for_empl` | `PAY_STAFF_CASH` | CNY |
| `tax_cash` | `c_paid_for_taxes` | `PAY_ALL_TAX` | CNY |

**当前阻断项：** qdata schema 使用 `operating_cf`/`investing_cf`/`financing_cf`，但 Tushare adapter 的部分输出仍使用 `net_operate_cash_flow`/`net_invest_cash_flow`/`net_finance_cash_flow`。这是 Canonical 字段名不一致，不是别名可以永久掩盖的问题；必须在 Dataset Contract 或 adapter 中统一，并加入列级断言。

### 5.5 `finance_indicators`

财务指标只提供比率和每股类字段，不能替代利润表、资产负债表的绝对金额。百分比字段统一为小数，`0.15` 表示 15%；倍数和周转率保持 ratio/turns，不做百分号换算。

| Canonical 字段 | Tushare `fina_indicator` | AkShare `stock_financial_analysis_indicator_em(indicator="按报告期")` | 变换 |
|---|---|---|---|
| `roe` | `roe` 或 `roe_waa` | `ROEJQ` | `/100` |
| `roa` | `roa` | `ZZCJLL` | `/100` |
| `gross_profit_margin` | `grossprofit_margin` | `XSMLL` | `/100` |
| `net_profit_margin` | `netprofit_margin` | `XSJLL` | `/100` |
| `debt_to_asset` | `debt_to_assets` | `ZCFZL` | `/100` |
| `current_ratio` | `current_ratio` | `LD` | ratio |
| `quick_ratio` | `quick_ratio` | `SD` | ratio |
| `asset_turnover` | `assets_turn` | `TOAZZL` | turns |
| `inventory_turnover` | `inv_turn` | `CHZZL` | turns |
| `receivables_turnover` | `ar_turn` | `YSZKZZL` | turns |
| `eps` | `eps` | `EPSJB` | CNY/股 |
| `bps` | `bps` | `BPS` | CNY/股 |
| `operating_revenue_yoy` | 使用 `fina_indicator` 对应同比字段或由收入报告期派生 | `TOTALOPERATEREVETZ` | 需固定百分比小数口径 |

官方 AkShare 当前文档列出 `ROEJQ`、`ZZCJLL`、`XSMLL`、`XSJLL`、`ZCFZL`、`LD`、`SD`、`TOAZZL`、`CHZZL`、`YSZKZZL` 等真实字段。当前本地 adapter 使用这些字段并将百分比字段除以 100；仍需补充固定样例和报告类型 PIT 测试。

### 5.6 `trading_calendar`

主源为 Tushare `trade_cal`：`cal_date -> date`、`is_open -> is_trading_day`、`pretrade_date` 作为辅助字段；交易所默认 SSE，A 股合并日历固定为 `XSHG_XSHE` 规则。AkShare Sina 日历只能作为 verification source。周末、法定节假日、临时休市必须在 fixture 中覆盖。

## 6. 89 个因子输入的全量映射

以下表是输入 Registry 的业务视图。财务字段先映射到第 5.4 节的 Canonical 字段，再沿 source binding 追溯到真实接口；因此派生项不会伪装成“供应商直接有这个字段”。

状态说明：`source` = 有明确 Canonical/source 路径；`derived_pending` = 源输入和公式可描述但未完成差分/PIT；`unresolved` = 不允许上线。

### 6.1 行情和估值 14 项

| Data Reference | 状态 | Canonical/source 路径 | 单位 |
|---|---|---|---|
| `daily.open` | source | `stock_daily.open` <- `tushare.daily.open` / AkShare `开盘`，qfq view | CNY/股 |
| `daily.high` | source | `stock_daily.high` <- `tushare.daily.high` / AkShare `最高`，qfq view | CNY/股 |
| `daily.low` | source | `stock_daily.low` <- `tushare.daily.low` / AkShare `最低`，qfq view | CNY/股 |
| `daily.close` | source | `stock_daily.close` <- `tushare.daily.close` / AkShare `收盘`，qfq view | CNY/股 |
| `daily.volume` | source | `stock_daily.volume` <- `vol` / `成交量`，`*100` | shares |
| `daily.amount` | source | `stock_daily.amount` <- `amount` / `成交额`，统一 CNY | CNY |
| `daily.turnover_rate` | local_verified | `stock_daily.turnover_rate` <- `换手率` 或 daily_basic，统一目标应为小数 | fraction |
| `daily.returns` | derived_pending | `daily.close_t / daily.close_t-1 - 1` | fraction |
| `valuation.market_cap` | source | `stock_valuation.market_cap` <- `daily_basic.total_mv*10000` / AkShare `总市值` | CNY |
| `valuation.circulating_market_cap` | source | `circ_mv*10000` / AkShare `流通市值` | CNY |
| `valuation.pe_ratio` | source | `daily_basic.pe` / AkShare `PE(静)` | ratio |
| `valuation.pb_ratio` | source | `daily_basic.pb` / AkShare `市净率` | ratio |
| `valuation.ps_ratio` | source | `daily_basic.ps_ttm` / AkShare `市销率` | ratio |
| `valuation.pcf_ratio` | derived_pending | AkShare `市现率`，或 `operating_cf_ttm / market_cap` | ratio |

### 6.2 财务 75 项

| Data Reference | 状态 | Canonical 输入或拒绝原因 |
|---|---|---|
| `fundamental.PEG` | source | `stock_valuation.peg_ratio` <- AkShare `stock_value_em.PEG值`；Tushare daily_basic 无此字段 |
| `fundamental.accounts_payable` | source | `financial_balance.accounts_payable` <- `balancesheet.acct_payable` / `ACCOUNTS_PAYABLE` |
| `fundamental.accounts_receivable` | source | `financial_balance.accounts_receivable` <- `accounts_receiv` / `ACCOUNTS_RECE` |
| `fundamental.adjusted_net_profit` | source | `financial_income.adjusted_net_profit` <- `net_after_nr_lp_correct` / `DEDUCT_PARENT_NETPROFIT` |
| `fundamental.administration_expense_ttm` | derived_pending | TTM(`financial_income.admin_expense`) |
| `fundamental.amortization` | unresolved | 无可靠的独立摊销 Canonical 字段；不得从 `depreciation_amortization` 猜拆 |
| `fundamental.asset_impairment_loss_ttm` | derived_pending | TTM(`financial_income.asset_impairment_loss`) |
| `fundamental.capital_reserve_fund_per_share` | derived_pending | `financial_balance.capital_reserve / total_shares` |
| `fundamental.cash_and_equivalents_per_share` | derived_pending | `financial_balance.cash_equivalents / total_shares` |
| `fundamental.cash_flow_to_price_ratio` | derived_pending | `financial_cashflow.operating_cf_ttm / valuation.market_cap`；需固定日期对齐 |
| `fundamental.cashflow_per_share_ttm` | derived_pending | `operating_cf_ttm / total_shares` |
| `fundamental.denominator` | unresolved | 通用占位名；必须替换为带业务语义的 reference |
| `fundamental.depreciation` | unresolved | 无可靠的独立折旧 Canonical 字段；不得从合计值猜拆 |
| `fundamental.development_expenditure` | unresolved | 当前核心三表绑定没有稳定、经验证的研发资本化字段 |
| `fundamental.earnings` | unresolved | 未说明归母/净利润、单季/YTD/TTM；禁止猜选 |
| `fundamental.earnings_quarterly` | unresolved | 未说明单季还原和利润口径 |
| `fundamental.eps` | source | `financial_income.eps` <- `basic_eps` / `BASIC_EPS` |
| `fundamental.eps_ttm` | derived_pending | `net_profit_parent_ttm / weighted_average_shares`；缺分母时 unavailable |
| `fundamental.financial_assets` | unresolved | 缺少受治理的组成定义和完整字段绑定 |
| `fundamental.financial_expense_ttm` | derived_pending | TTM(`financial_income.financial_expense`) |
| `fundamental.financial_liability` | unresolved | 缺少受治理的有息金融负债组成定义 |
| `fundamental.financing_cash_growth_rate` | derived_pending | YoY(TTM(`financial_cashflow.financing_cf`)) |
| `fundamental.goods_sale_and_service_render_cash_ttm` | derived_pending | TTM(`financial_cashflow.goods_service_cash`) |
| `fundamental.gross_profit_ttm` | derived_pending | `operating_revenue_ttm - operating_cost_ttm` |
| `fundamental.inc_revenue_yoy` | derived_pending | YoY(`financial_income.operating_revenue`)；或使用受验证的 indicator 字段 |
| `fundamental.inc_total_revenue_yoy` | derived_pending | YoY(`financial_income.total_revenue`) |
| `fundamental.income_tax_expense` | source | `financial_income.income_tax_expense` <- `income_tax` / `INCOME_TAX` |
| `fundamental.interest_carry_current_liability` | unresolved | 缺少有息流动负债组成字段 |
| `fundamental.interest_expense` | source_verified | `financial_income.interest_expense`；AkShare `INTEREST_EXPENSE` 已见，本地 Tushare 当前字段需 fixture 确认 |
| `fundamental.interest_free_current_liability` | unresolved | 依赖前项，不能用全部流动负债替代 |
| `fundamental.inventory` | source | `financial_balance.inventory` <- `inventories` / `INVENTORY` |
| `fundamental.market_cap` | source | alias `valuation.market_cap`，不复制数据 |
| `fundamental.net_asset_growth_rate` | derived_pending | YoY(`financial_balance.equity_parent`) |
| `fundamental.net_asset_per_share` | derived_pending | `equity_parent / total_shares` |
| `fundamental.net_assets_per_share` | source | alias `fundamental.net_asset_per_share` |
| `fundamental.net_debt` | derived_pending | `short_term_loan + long_term_debt + bonds_payable - cash_equivalents` |
| `fundamental.net_finance_cash_flow_ttm` | derived_pending | TTM(`financial_cashflow.financing_cf`) |
| `fundamental.net_interest_expense` | derived_pending | TTM(`interest_expense - interest_income`) |
| `fundamental.net_invest_cash_flow_ttm` | derived_pending | TTM(`financial_cashflow.investing_cf`) |
| `fundamental.net_operate_cash_flow_per_share` | derived_pending | `operating_cf_ttm / total_shares` |
| `fundamental.net_operate_cash_flow_ttm` | derived_pending | TTM(`financial_cashflow.operating_cf`) |
| `fundamental.net_operate_cashflow_growth_rate` | derived_pending | YoY(`operating_cf_ttm`) |
| `fundamental.net_profit` | source | `financial_income.net_profit` <- `n_income` / `NETPROFIT`；当前报告累计值 |
| `fundamental.net_profit_margin_pct` | derived_pending | `net_profit_ttm / operating_revenue_ttm * 100`；reference 名带 pct，输出百分数点 |
| `fundamental.net_profit_ttm` | derived_pending | TTM(`financial_income.net_profit`) |
| `fundamental.net_working_capital` | derived_pending | `current_assets - current_liabilities` |
| `fundamental.non_operating_net_profit_ttm` | derived_pending | TTM(`non_operating_income - non_operating_expense`) |
| `fundamental.non_recurring_gain_loss` | derived_pending | `net_profit_parent - adjusted_net_profit`；需确认同口径 |
| `fundamental.np_parent_company_owners_ttm` | derived_pending | TTM(`financial_income.net_profit_parent`) |
| `fundamental.numerator` | unresolved | 通用占位名；必须替换为带业务语义的 reference |
| `fundamental.operate_net_income` | source_verified | qdata schema 有字段；AkShare 有对应指标，但 Tushare raw field 和主表绑定仍需 fixture |
| `fundamental.operating_assets` | unresolved | 必须冻结经营资产组成，不得把总资产直接当经营资产 |
| `fundamental.operating_cash_flow` | source | alias `financial_cashflow.operating_cf`；当前报告累计值 |
| `fundamental.operating_cost` | source | `financial_income.operating_cost` <- `oper_cost` / `OPERATE_COST` |
| `fundamental.operating_cost_ttm` | derived_pending | TTM(`financial_income.operating_cost`) |
| `fundamental.operating_liability` | unresolved | 必须冻结经营负债组成，不得把总负债直接当经营负债 |
| `fundamental.operating_profit` | source | `financial_income.operating_profit` <- `operate_profit` / `OPERATE_PROFIT` |
| `fundamental.operating_profit_per_share` | derived_pending | `operating_profit / total_shares` |
| `fundamental.operating_profit_per_share_ttm` | derived_pending | `operating_profit_ttm / total_shares` |
| `fundamental.operating_profit_ttm` | derived_pending | TTM(`financial_income.operating_profit`) |
| `fundamental.operating_revenue_per_share` | derived_pending | `operating_revenue / total_shares` |
| `fundamental.operating_revenue_per_share_ttm` | derived_pending | `operating_revenue_ttm / total_shares` |
| `fundamental.operating_revenue_ttm` | derived_pending | TTM(`financial_income.operating_revenue`) |
| `fundamental.pb_ratio` | source | alias `valuation.pb_ratio` |
| `fundamental.retained_earnings` | source | `financial_balance.undistributed_profit` <- `undistr_porfit` / `UNASSIGN_RPOFIT` |
| `fundamental.retained_earnings_per_share` | derived_pending | `undistributed_profit / total_shares` |
| `fundamental.revenue` | source | alias `financial_income.operating_revenue`；当前报告累计值 |
| `fundamental.sale_expense_ttm` | derived_pending | TTM(`financial_income.sale_expense`) |
| `fundamental.surplus_reserve_fund_per_share` | derived_pending | `surplus_reserve / total_shares` |
| `fundamental.total_assets` | source | `financial_balance.total_assets` <- `total_assets` / `TOTAL_ASSETS` |
| `fundamental.total_operating_cost_per_share` | derived_pending | `total_operating_cost / total_shares` |
| `fundamental.total_operating_revenue_ttm` | derived_pending | TTM(`financial_income.total_revenue`) |
| `fundamental.total_profit_growth_rate` | derived_pending | YoY(TTM(`financial_income.total_profit`)) |
| `fundamental.total_profit_ttm` | derived_pending | TTM(`financial_income.total_profit`) |
| `fundamental.value_change_profit_ttm` | derived_pending | TTM(`financial_income.fair_value_change_income`) |

这张表把“来源可追溯”和“现在可上线”分开了。特别是 `derived_pending` 不能直接返回全 NaN 面板并标记成功；必须在 Provider capability 中报 `unavailable`，直到公式、PIT、差分和覆盖测试完成。

## 7. 时间、报告类型和 TTM 规则

### 7.1 财务 PIT

对每个评价交易日 `t`：

```text
available_time(record) <= evaluation_cutoff(t)
```

若官方接口只有公告日期没有时间，默认下一交易日开盘可用。若同一 `report_date` 有多条记录：

1. 先按 `report_type_policy` 保留合并报表；
2. 再在评价日可见的记录中按 `available_time` 取最新修订；
3. 保留原始 `ann_date`、`f_ann_date`、`pub_date`、`report_type` 和 source revision；
4. 后续重述不能回填到重述前的评价日。

Tushare 官方三表都暴露报告类型，主要类型包括合并报表、单季合并、调整后/调整前、母公司报表等。当前默认策略为合并报表 `report_type=1`；例外必须另建 reference，不能在同一字段里隐式混用。

### 7.2 TTM

现金流、收入、成本、利润和费用是累计报告口径时：

```text
FY:   TTM = CurrentFY
Q1:   TTM = CurrentQ1 + PreviousFY - PreviousYearQ1
H1:   TTM = CurrentH1 + PreviousFY - PreviousYearH1
9M:   TTM = Current9M + PreviousFY - PreviousYear9M
```

禁止把 Q1、H1、9M、FY 四个累计值直接相加。TTM 还需要上一年度同报告期和上一年度年报，不能只用因子输出窗口前的自然日数量推断。

## 8. 可验证 fixture 规范

每个 source binding 至少需要以下固定 fixture：

| fixture | 目的 |
|---|---|
| `000001.SZ` / `600519.SH` 日线 | 检查代码、日期、OHLC、手到股、千元到元、停牌空缺 |
| 同一代码除权前后 | 检查 raw/qfq/hfq、anchor 和 returns |
| 同一交易日 Tushare + AkShare | 检查 OHLC、volume、amount、turnover 的容差和单位 |
| `daily_basic` 与 `stock_value_em` 同日 | 检查市值单位、PE/PB/PS、PEG/PCF 的来源差异 |
| 一季报、半年报、三季报、年报 | 检查报告期、累计口径和 TTM |
| 财报更正样例 | 检查 `pub_date`、revision 和历史 PIT |
| 银行/保险/证券样例 | 检查 `comp_type`，不能把金融公司财务结构套成一般工商业 |
| 周末、节假日、临时休市 | 检查 trading calendar 和 warmup |
| 缺字段、`--`、空值 | 检查 `VALID_NULL` 与 `DATA_GAP` 区分 |

每个 fixture 要保存 raw response fingerprint、请求参数、采集时间、SDK 版本、转换版本、预期列和数值容差。联网验证不能只写“接口返回正常”。

## 9. 本地一致性检查清单

### 必须修复后才可把 source 标为 verified

1. 统一 `turnover_rate`：factor-facing 目标采用小数；Canonical overlay、schema、所有 adapter、`daily_basic` 派生写入统一。
2. 统一现金流字段：`operating_cf`/`investing_cf`/`financing_cf`，或正式把 `net_*_cash_flow` 注册为 alias 并在写入边界归一。
3. Tushare 三表保留 `ann_date`、`f_ann_date`、`end_date`、`report_type`，禁止在 `get_financial` 中只留下一个日期。
4. 财务 adapter 不得用“存在同名字段”代替实际 Tushare 字段确认；需要当前 SDK/API fixture。
5. `stock_valuation` 的 `pcf_ratio`、`peg_ratio`、`turnover_ratio` 记录是 direct、derived 还是 supplement，不能混成同一来源。
6. AkShare 三表冻结所需原始列名和 `REPORT_TYPE`/`NOTICE_DATE` 语义，避免依赖 200+ 列的顺序或模糊同义名。
7. 所有 `derived_pending` 和 `unresolved` 都进入 capability registry；没有绑定不得被 factor catalog 标为 active。

### 验收命令/检查

```bash
# 1. 文档和补丁格式
git diff --check

# 2. 检查当前主绑定是否存在
rg -n "tushare\.daily|tushare\.daily_basic|tushare\.adj_factor|tushare\.(income|balancesheet|cashflow)|akshare\.eastmoney" src/qdata/providers/registry.py

# 3. 检查关键单位变换
rg -n "\* 1000|\* 10000|\* 100|turnover_rate.*100|amount.*1000|volume.*100" src/qdata/data/tushare_adapter.py src/qdata/data/akshare_adapter.py src/qdata/data/normalize.py

# 4. 检查因子 reference 的全集和本表一致
rg -o 'daily\.[a-z_]+|valuation\.[a-z_]+' /Users/fengzhi/Downloads/git2/factor-compute/src/factor_compute -g '*.py' | sort -u
rg -o 'fundamental\.[A-Za-z_]+' /Users/fengzhi/Downloads/git2/factor-compute/src/factor_compute -g '*.py' | sort -u
```

以上命令只能验证文本和本地映射存在，不能替代联网 fixture、PIT 反例和数值差分。正式 CI 需要把 fixture 结果和 source binding 版本一起保存。

## 10. 完成门槛

本文件完成“字段需求和来源设计”，不代表数据项目已经完成。数据接口与因子真正对齐，需要达到：

1. 89 个 reference 均有机器可读记录和唯一 canonical binding；
2. `source` 项完成单位、时间、覆盖和跨源差分测试；
3. `derived_pending` 完成公式版本、TTM/PIT、差分和回放测试；
4. `unresolved` 要么补齐定义和源字段，要么从 active catalog 删除；
5. `factor-compute` 只消费 `InputContract`，不再自行猜供应商字段、复权和单位；
6. strict 模式拒绝 `latest`、未绑定字段、单位冲突、PIT 违规和缺少 provenance 的结果。

在这些条件满足前，最准确的完成度表述是：**来源已经基本盘点，契约还没有完全闭环；可先进入规范冻结和 fixture 建设，不能宣称 89 个输入全部可生产使用。**
