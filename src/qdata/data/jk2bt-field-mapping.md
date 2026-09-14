# jk2bt API 字段映射大全

> **定位**：`jk2bt.data` 封装库字段 → 项目标准字段的统一映射表。
> jk2bt 自身封装了多个数据源（东方财富、百度等），字段名多为英文。

---

# 行情

## `jk2bt.data.market.stock.get_stock_daily()` — 日 K 线

**对应方法**：`get_stock_daily`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |
| `adjust` | `qfq` 硬编码 |

## `jk2bt.data.market.minute.get_stock_minute()` — 分钟 K 线

**对应方法**：`get_stock_minute`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |

## `jk2bt.data.market.index.get_index_daily()` — 指数日线

**对应方法**：`get_index_daily`

列映射同行情日 K 线。

## `jk2bt.data.market.stock.get_limit_list()` — 涨跌停板明细

**对应方法**：`get_limit_list`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `limit_type` | `limit_type` |

---

# 估值

## `self._adapter.get_stock_valuation_baidu()` — 百度估值

**对应方法**：`get_valuation`

⚠️ 底层 API 返回中文列名（市盈率/市净率等），通过 jk2bt 的内部 normalize 映射到英文。

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `pe` | `pe_ratio` |
| `pb` | `pb_ratio` |
| `market_cap` | `market_cap` |
| `circulated_market_cap` | `circulating_market_cap` |
| `ps` | `ps_ratio` |
| `pcf` | `pcf_ratio` |

## `self._adapter.get_stock_pe_pb()` — 指数 PE/PB

**对应方法**：`get_index_valuation`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `pe` | `pe` |
| `pb` | `pb` |

---

# 财务

## `self._adapter.get_income_statement()` — 利润表

**对应方法**：`get_financial(table="income")`

返回 jk2bt 原生财务字段。

## `jk2bt.data.finance.get_dividend_info()` — 分红

**对应方法**：`get_dividend`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `cash_dividend` | `cash_dividend` |
| `stock_dividend` | `stock_dividend` |
| `stock_split` | `stock_split` |
| `ex_date` | `ex_date` |

## `jk2bt.data.finance.margin.get_margin_trading()` — 融资融券

**对应方法**：`get_margin_trading`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `margin_balance` | `margin_balance` |
| `margin_buy` | `margin_buy` |
| `margin_repay` | `margin_repay` |
| `short_balance` | `short_balance` |
| `short_sell` | `short_sell` |

## `jk2bt.data.market.money_flow.get_money_flow()` — 资金流向

**对应方法**：`get_money_flow`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `net_inflow` | `net_inflow` |

## `jk2bt.data.market.north_money.get_north_money()` — 北向资金

**对应方法**：`get_north_money`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `net_inflow` | `net_inflow` |

## `jk2bt.data.finance.analyst_forecast.get_analyst_forecast()` — 分析师预测

**对应方法**：`get_analyst_forecast`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `year` | `year` |
| `num_analysts` | `num_analysts` |
| `eps_mean` | `eps_mean` |
| `eps_min` | `eps_min` |
| `eps_max` | `eps_max` |

## `jk2bt.data.finance.shareholder.get_shareholder_data()` — 股东人数

**对应方法**：`get_shareholder_data`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `shareholder_count` | `shareholder_count` |

---

# 宏观

## `jk2bt.data.macro.get_macro_indicator()` — 宏观指标

**对应方法**：`get_macro_indicator`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `指标值` | `value`（按 indicator_type 动态命名） |

---

# 行业

## `jk2bt.data.market.industry_sw.get_stock_industry()` — 行业分类

**对应方法**：`get_industry_classification`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `symbol` | `symbol` |
| `industry` | `industry_name` |
| `level` | `level` |

## `jk2bt.data.market.industry_sw.SW_LEVEL1_CODES` — 行业列表

**对应方法**：`get_industry_list`

返回申万一级行业名称列表。

## `jk2bt.data.market.industry.get_industry_daily()` — 行业日线

**对应方法**：`get_industry_daily`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |
| `change_pct` | `change_pct` |

---

# 辅助

## `jk2bt.data.finance.company_info.get_stock_info()` — 股票信息

**对应方法**：`get_stock_info`

| jk2bt 字段 | 标准字段 |
|------------|----------|
| `symbol` | `symbol` |
| `name` | `name` |
| `industry` | `industry` |
| `list_date` | `list_date` |

## `jk2bt.data.market.stock.get_trading_calendar()` — 交易日历

**对应方法**：`get_trading_calendar`

返回 `pd.DatetimeIndex`。

---

# 参数映射

| 参数 | 标准值 | jk2bt 值 |
|------|--------|----------|
| `adjust` | `qfq` | `"qfq"`（get_stock_daily 内硬编码） |
| `adjust` | `hfq` | `"hfq"` |
| `adjust` | `none` | `""` |
