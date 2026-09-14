# Mock 数据源字段映射大全

> **定位**：Mock 数据源生成的数据字段 → 项目标准字段的统一映射表。
> Mock 数据源通过确定性随机数生成模拟数据，字段名与标准字段一致。

Mock 数据源的字段名**已与项目标准字段一致**（因为本身就是为测试设计的），因此仅列出每种方法返回的字段。

---

# 行情

## `get_stock_daily()`

返回列：`open`, `high`, `low`, `close`, `volume`, `amount`, `turnover_rate`

价格使用几何布朗运动模拟，成交量使用对数正态分布。

## `get_stock_minute()`

返回列：`open`, `high`, `low`, `close`, `volume`, `amount`

日内价格按 U 型成交量分布模拟。

## `get_call_auction()`

返回列：`price`, `volume`, `amount`, `bid_volume`, `ask_volume`

集合竞价价格在 ±2% 范围内收敛。

---

# 估值

## `get_valuation()`

返回列：`pe_ratio`, `pb_ratio`, `ps_ratio`, `pcf_ratio`, `market_cap`, `circulating_market_cap`

估值在合理范围内随机（PE 10-50，PB 1-5 等）。

## `get_index_valuation()`

返回列：`pe`, `pb`

---

# 财务

## `get_financial(table="income|balance|cashflow")`

返回完整的财务三大报表，列名为**中文**（需映射为英文标准列），约 50+ 字段。

## `get_finance_indicators()`

返回列：`roe`, `roa`, `gross_profit_margin`, `net_profit_margin`, `debt_to_asset`, `current_ratio`, `quick_ratio`, `asset_turnover`, `inventory_turnover`, `receivables_turnover`

## `get_dividend()`

返回列：`cash_dividend`, `stock_dividend`, `stock_split`, `ex_date`

---

# 指数

## `get_index_daily()`

返回列：`open`, `high`, `low`, `close`, `volume`, `amount`

不同指数有不同的价格区间（沪深300：3000-5000，创业板2000-4000 等）。

## `get_index_components()`

返回 `list[str]`：30-1000 只成分股代码。

---

# 行业

## `get_industry_daily()`

返回列：`open`, `high`, `low`, `close`, `volume`, `amount`, `change_pct`

## `get_industry_list()`

返回 `list[str]`：SW L1/L2/L3 行业名称。

## `get_industry_classification()`

返回列：`symbol`, `industry`, `industry_code`

---

# 宏观

## `get_bond_yield()`

返回列：`yield_1y`, `yield_5y`, `yield_10y`, `yield_30y`

## `get_macro_indicator(indicator_type)`

按类型返回不同指标：`shibor` / `cpi_yoy` / `ppi_yoy` / `pmi`

---

# 资金/融资

## `get_money_flow()`

返回列：`net_inflow`, `net_inflow_small`, `net_inflow_medium`, `net_inflow_large`, `net_inflow_super`

## `get_north_money()`

返回列：`net_inflow`, `buy_amount`, `sell_amount`

## `get_north_money_holdings()`

返回列：`hold_shares`, `hold_ratio`, `hold_amount`

## `get_margin_trading()`

返回列：`margin_balance`, `margin_buy`, `margin_repay`, `short_balance`, `short_sell`

---

# 股东

## `get_shareholder_data()`

返回列：`num_shareholders`, `num_shareholders_change`, `avg_hold_shares`

## `get_top_shareholders()` / `get_top10_float_shareholders()`

返回列：`shareholder_name`, `hold_shares`, `hold_ratio`, `hold_change`（每次 10 名股东）

## `get_institution_holdings()`

返回列：`inst_count`, `inst_hold_ratio`, `inst_hold_shares`, `inst_hold_change`

---

# 辅助

## `get_trading_calendar()`

返回 `pd.DatetimeIndex`：排除周末和法定节假日的交易日。

## `get_stock_info()`

返回 `dict`：`name`, `industry`, `list_date`, `special_name`（来源于真实股票映射表）。

---

# 基金/ETF

## `get_etf_list()`

返回列：`symbol`, `name`, `etf_type`

## `get_etf_hist()`

返回列：`open`, `high`, `low`, `close`, `volume`, `amount`

## `get_fund_nav()`

返回列：`nav`, `acc_nav`, `change_pct`

## `get_convert_bond_list()`

返回列：`symbol`, `name`, `underlying_symbol`, `bond_price`, `premium_ratio`

## `get_fund_portfolio()`

返回列：`symbol`, `name`, `hold_amount`, `hold_ratio`

---

# 概念

## `get_concept_list()`

返回列：`symbol`, `name`（200-500 个板块）

## `get_concept_constituents()`

返回列：`symbol`, `name`
