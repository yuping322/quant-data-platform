# JoinQuant API 字段映射大全

> **定位**：JoinQuant (聚宽) 数据源 API 原始字段 → 项目标准字段的统一映射表。
> 聚宽通过 `jqdata`/`jqdatasdk` Python SDK 访问，字段名已基本为英文标准格式。

## 使用方式

| 模式 | 包 | 说明 |
|------|-----|------|
| 平台模式 | `jqdata`（内嵌） | 在聚宽研究环境中直接可用 |
| 本地模式 | `jqdatasdk`（pip） | 本地通过 SDK 认证后访问 |

---

# 个股行情

## `get_price()` — 日 K 线

**对应方法**：`get_stock_daily`

| JQ SDK 字段 | 标准字段 | 说明 |
|-------------|----------|------|
| `open` | `open` | 开盘价 |
| `high` | `high` | 最高价 |
| `low` | `low` | 最低价 |
| `close` | `close` | 收盘价 |
| `volume` | `volume` | 成交量 |
| `money` | `amount` | 成交额（需重命名） |
| `turnover_ratio` | `turnover_rate` | 换手率（/100 后为小数） |

## `get_price()` — 分钟 K 线

**对应方法**：`get_stock_minute`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `money` | `amount` |

---

# 估值数据

## `get_valuation()` — 估值

**对应方法**：`get_valuation`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `pe_ratio` | `pe_ratio` |
| `pb_ratio` | `pb_ratio` |
| `ps_ratio` | `ps_ratio` |
| `pcf_ratio` | `pcf_ratio` |
| `market_cap` | `market_cap` |
| `circulating_market_cap` | `circulating_market_cap` |

> 聚宽返回的字段名已与标准字段一致，无需重命名。

---

# 财务数据

## `get_fundamentals()` — 财务报表

**对应方法**：`get_financial`

通过 Query 对象过滤，返回原始 JoinQuant 数据库字段。`table` 参数映射：

| 参数值 | 聚宽表 |
|--------|--------|
| `income` | `finance.STK_INCOME_STATEMENT` |
| `balance` | `finance.STK_BALANCE_SHEET` |
| `cashflow` | `finance.STK_CASHFLOW_STATEMENT` |

## `get_fundamentals()` — 财务指标

**对应方法**：`get_finance_indicators`

| JQ SDK 字段 | 标准字段 | 说明 |
|-------------|----------|------|
| `roe` | `roe` | ROE（/100 后为小数） |
| `roa` | `roa` | ROA（/100 后为小数） |
| `gross_profit_margin` | `gross_profit_margin` | 毛利率（/100 后为小数） |
| `net_profit_margin` | `net_profit_margin` | 净利率（/100 后为小数） |
| `debt_to_asset` | `debt_to_asset` | 资产负债率（/100 后为小数） |
| `current_ratio` | `current_ratio` | 流动比率 |
| `quick_ratio` | `quick_ratio` | 速动比率 |
| `asset_turnover` | `asset_turnover` | 总资产周转率 |
| `inventory_turnover` | `inventory_turnover` | 存货周转率 |
| `receivables_turnover` | `receivables_turnover` | 应收账款周转率 |

---

# 分红

## `get_dividends()` — 分红

**对应方法**：`get_dividend`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `dividend_cash` | `cash_dividend` |
| `dividend_stock` | `stock_dividend` |
| `transfer_stock` | `stock_split` |

---

# 指数

## `get_price()` — 指数日线

**对应方法**：`get_index_daily`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `money` | `amount` |

---

# 资金流向

## `get_money_flow()` — 资金流

**对应方法**：`get_money_flow`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `net_amount_main` | `net_inflow` |
| `net_amount_xl` | `net_inflow_super` |
| `net_amount_l` | `net_inflow_large` |
| `net_amount_m` | `net_inflow_medium` |
| `net_amount_s` | `net_inflow_small` |

---

# 融资融券

## `get_mtss()` — 融资融券

**对应方法**：`get_margin_trading`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `fin_value` | `margin_balance` |
| `fin_buy_value` | `margin_buy` |
| `fin_refund_value` | `margin_repay` |
| `sec_value` | `short_balance` |
| `sec_sell_value` | `short_sell` |

---

# 其他

## `get_extras()` — 额外数据

**对应方法**：
- `get_fund_nav`：`unit_net_value` → `nav`
- `get_st_stocks`：`is_st` → 过滤 ST 标记

## `get_consensus_predict()` — 分析师预测

**对应方法**：`get_analyst_forecast`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `predict_year` | `year` |
| `inst_num` | `num_analysts` |
| `eps_avg` | `eps_mean` |
| `eps_min` | `eps_min` |
| `eps_max` | `eps_max` |

## `get_num_shareholders()` — 股东人数

**对应方法**：`get_shareholder_data`

| JQ SDK 字段 | 标准字段 |
|-------------|----------|
| `share_holders` | `num_shareholders` |
| `avg_holdings` | `avg_hold_shares` |

---

# 参数映射

| 参数 | 标准值 | JoinQuant SDK 值 |
|------|--------|-----------------|
| `adjust` | `qfq` | `"pre"` |
| `adjust` | `hfq` | `"post"` |
| `adjust` | `none` | `"none"` |
| `freq` | `5min` | `"5m"` |
| `freq` | `1min` | `"1m"` |
| `symbol` | `000001.XSHE` | 聚宽采用 `XN*` 后缀 |
