# Tushare Pro API 字段映射大全

> **定位**：Tushare Pro API 原始字段 → 项目标准字段的统一映射表。
> 所有 `tushare_adapter.py` 中的方法必须引用此文档定义的标准字段名。

## 命名规范

| 维度 | 规范 | 示例 |
|------|------|------|
| 原始字段 | 保留 Tushare Pro API 原始名 | `trade_date`, `pct_chg`, `ts_code` |
| 标准字段 | 统一 `snake_case`，语义完整 | `pe_ratio`, `change_pct` |
| date 列 | 统一保留 `"date"` | `date` |
| symbol 列 | 统一保留 `"symbol"` | `symbol` |
| 数值单位 | 金额统一为元，比率统一为小数 | |

## 单位修正

| 修正类型 | 乘数 | 影响列 | 说明 |
|----------|------|--------|------|
| amount ×1000 | 1000 | `amount` | Tushare 千元 → 元 |
| market_cap ×10000 | 10000 | `market_cap`, `circulating_market_cap` | Tushare 万元 → 元 |
| volume ×100 | 100 | `volume` | Tushare 手 → 股 |

---

# 个股 API

## `pro_bar()` / `pro.daily()` — 日 K 线

**对应方法**：`get_stock_daily`

| Tushare 字段 | 标准字段 | 类型 | 说明 |
|-------------|----------|------|------|
| `trade_date` | `date` | str | 交易日 |
| `open` | `open` | float | 开盘价 |
| `high` | `high` | float | 最高价 |
| `low` | `low` | float | 最低价 |
| `close` | `close` | float | 收盘价 |
| `pre_close` | `pre_close` | float | 昨收价 |
| `vol` | `volume` | float | 成交量（股，×100 ✅） |
| `amount` | `amount` | float | 成交额（元，×1000 后） |
| `pct_chg` | `change_pct` | float | 涨跌幅（小数） |
| `change` | `change` | float | 涨跌额 |

## `pro.mindex_bar()` — 分钟 K 线

**对应方法**：`get_stock_minute`

| Tushare 字段 | 标准字段 | 类型 | 说明 |
|-------------|----------|------|------|
| `trade_time` | `date` | str | 交易时间（指数） |
| `open` | `open` | float | 开盘价 |
| `high` | `high` | float | 最高价 |
| `low` | `low` | float | 最低价 |
| `close` | `close` | float | 收盘价 |
| `vol` | `volume` | float | 成交量 |
| `amount` | `amount` | float | 成交额 |

## `pro.daily_basic()` — 每日估值

**对应方法**：`get_valuation`

| Tushare 字段 | 标准字段 | 类型 | 说明 |
|-------------|----------|------|------|
| `trade_date` | `date` | str | 交易日（指数） |
| `pe` | `pe_ratio_static` | float | 市盈率（静态） |
| `pe_ttm` | `pe_ratio_ttm` | float | 市盈率（TTM） |
| `pb` | `pb_ratio` | float | 市净率 |
| `ps` | `ps_ratio_static` | float | 市销率 |
| `ps_ttm` | `ps_ratio_ttm` | float | 市销率（TTM） |
| `total_mv` | `market_cap` | float | 总市值（元，×10000 后） |
| `circ_mv` | `circulating_market_cap` | float | 流通市值（元，×10000 后） |
| `turnover_rate` | `turnover_rate` | float | 换手率（小数） |

## `pro.income()` — 利润表

**对应方法**：`get_financial(table="income")`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `end_date` | `date` |
| `revenue` | `operating_revenue` |
| `total_revenue` | `total_revenue` |
| `cost` | `operating_cost` |
| `operate_cost` | `operating_cost` |
| `operate_profit` | `operating_profit` |
| `total_profit` | `total_profit` |
| `net_profit` | `net_profit` |
| `net_profit_atsopc` / `net_profit_parent` | `net_profit_parent` |
| `sale_expense` | `sale_expense` |
| `admin_expense` | `admin_expense` |
| `manage_expense` | `admin_expense` |
| `financial_expense` | `financial_expense` |
| `rd_expense` | `research_expense` |
| `invest_income` | `invest_income` |
| `eps` / `basic_eps` | `eps` |
| `diluted_eps` | `diluted_eps` |
| `income_tax` / `income_tax_expense` | `income_tax_expense` |
| `adjusted_net_profit` / `deduct_parent_netprofit` | `adjusted_net_profit` |

## `pro.balancesheet()` — 资产负债表

**对应方法**：`get_financial(table="balance")`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `end_date` | `date` |
| `total_assets` | `total_assets` |
| `total_liabilities` | `total_liabilities` |
| `total_equity` | `total_equity` |
| `parent_equity` | `equity_parent` |
| `current_assets` | `current_assets` |
| `current_liabilities` | `current_liabilities` |
| `noncurrent_assets` | `non_current_assets` |
| `noncurrent_liabilities` | `non_current_liabilities` |
| `inventory` | `inventory` |
| `accounts_receivable` | `accounts_receivable` |
| `accounts_payable` | `accounts_payable` |
| `cash_equivalents` | `cash_equivalents` |
| `fixed_assets` | `fixed_assets` |
| `intangible_assets` | `intangible_assets` |
| `total_shares` | `total_shares` |

## `pro.cashflow()` — 现金流量表

**对应方法**：`get_financial(table="cashflow")`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `end_date` | `date` |
| `net_operate_cash_flow` / `operate_cash_flow` | `net_operate_cash_flow` |
| `goods_sale_cash` / `sales_goods_cash` | `goods_service_cash` |
| `net_invest_cash_flow` | `net_invest_cash_flow` |
| `net_finance_cash_flow` | `net_finance_cash_flow` |
| `change_in_cash` | `change_in_cash` |

## `pro.fina_indicator()` — 财务指标

**对应方法**：`get_finance_indicators`

| Tushare 字段 | 标准字段 | 说明 |
|-------------|----------|------|
| `end_date` | `date` | 报告期（指数） |
| `roe` / `roe_avg` | `roe` | ROE（小数） |
| `roa` / `roa_avg` | `roa` | ROA（小数） |
| `gross_profit_margin` | `gross_profit_margin` | 毛利率（小数） |
| `net_profit_margin` | `net_profit_margin` | 净利率（小数） |
| `debt_to_asset` | `debt_to_asset` | 资产负债率（小数） |
| `current_ratio` | `current_ratio` | 流动比率 |
| `quick_ratio` | `quick_ratio` | 速动比率 |
| `asset_turnover` | `asset_turnover` | 总资产周转率 |
| `inventory_turnover` | `inventory_turnover` | 存货周转率 |
| `receivables_turnover` | `receivables_turnover` | 应收账款周转率 |
| `eps` / `basic_eps` | `eps` | 基本每股收益 |
| `bps` | `bps` | 每股净资产 |
| `revenue` / `operating_revenue` | `revenue` | 营业收入 |

## `pro.dividend()` — 分红送转

**对应方法**：`get_dividend`, `get_dividend_plan`

| Tushare 字段 | 标准字段 | 说明 |
|-------------|----------|------|
| `ex_date` / `div_listed_date` | `ex_date` | 除权除息日 |
| `pay_date` | `pay_date` | 分红到账日 |
| `cash_dividend` | `cash_dividend` | 现金分红（每股） |
| `stk_dvd_ratio` / `stock_dividend` | `stock_dividend` | 送股（每股） |
| `stk_coverage` / `stock_split` | `stock_split` | 转增（每股） |
| `ann_date` | `date` | 公告日期 |
| `cash_dvd_per_share` | `cash_dividend` | 现金分红（备选列） |

## `pro.moneyflow()` — 个股资金流向

**对应方法**：`get_money_flow`

| Tushare 字段 | 标准字段 | 说明 |
|-------------|----------|------|
| `trade_date` | `date` | 交易日（指数） |
| `buy_elg_amount` - `sell_elg_amount` | `super_large_net_inflow` | 超大单净流入（元） |
| `buy_lg_amount` - `sell_lg_amount` | `large_net_inflow` | 大单净流入（元） |
| `buy_md_amount` - `sell_md_amount` | `medium_net_inflow` | 中单净流入（元） |
| `buy_sm_amount` - `sell_sm_amount` | `small_net_inflow` | 小单净流入（元） |
| `net_mf_amount` | `net_inflow` | 净流入总额（元） |

## `pro.moneyflow_hsgt()` — 沪深港通资金

**对应方法**：`get_north_money`, `get_south_money`

| Tushare 字段 | 标准字段 | 说明 |
|-------------|----------|------|
| `trade_date` | `date` | 交易日（指数） |
| `ggt_ss_netbuy` | `net_inflow` | 沪股通净买入 |
| `ggt_sz_netbuy` | `net_inflow` | 深股通净买入 |
| `north_netbuy` | `net_inflow` | 北向净买入 |
| `south_netbuy` / `south_money` | `net_inflow` | 南向净买入 |
| `hgt_netbuy` | `buy_amount` | 沪股通买入额 |
| `sgt_netbuy` | `sell_amount` | 深股通卖出额 |

## `pro.hk_hold()` — 沪深港通持股

**对应方法**：`get_north_money_holdings`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` / `ann_date` | `date` |
| `vol` | `hold_shares` |
| `amount` | `hold_amount` |

## `pro.margin()` — 融资融券

**对应方法**：`get_margin_trading`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |
| `rzye` | `margin_balance` |
| `rzmre` | `margin_buy` |
| `rqyl` | `short_balance` |
| `rqmcl` | `short_repay` |

## `pro.top_list()` — 龙虎榜

**对应方法**：`get_dragon_tiger_list`, `get_dragon_tiger_summary`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |
| `ts_code` | `symbol` |
| `pct_chg` | `change_pct` |
| `buy` | `buy_amount` |
| `sell` | `sell_amount` |

## `pro.stk_holdernum()` — 股东人数

**对应方法**：`get_shareholder_data`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` / `ann_date` | `date` |
| `holder_num` | `shareholder_count` |

## `pro.forecast()` — 业绩预告

**对应方法**：`get_performance_forecast`, `get_analyst_forecast`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `ann_date` | `date` |
| `end_date` | `report_date` |

## `pro.express()` — 业绩快报

**对应方法**：`get_performance_express`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `ann_date` | `date` |
| `end_date` | `report_date` |

## `pro.fina_mainbz()` — 营收构成

**对应方法**：`get_revenue_composition`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `end_date` | `date` |
| `bz_item` | `segment_name` |
| `bz_type` | `segment_type` |
| `revenue` | `revenue` |
| `cost` | `cost` |
| `profit` | `profit` |

## `pro.adj_factor()` — 复权因子

**对应方法**：`get_adj_factor`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |
| `adj_factor` | `adj_factor` |

---

# 指数 API

## `pro.index_daily()` — 指数日线

**对应方法**：`get_index_daily`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `vol` | `volume` |
| `amount` | `amount` |

## `pro.index_weekly()` — 指数周线

**对应方法**：`get_index_weekly`

列名同上，`trade_date` → `date`, `vol` → `volume`

## `pro.index_monthly()` — 指数月线

**对应方法**：`get_index_monthly`

列名同上

## `pro.index_dailybasic()` — 指数估值

**对应方法**：`get_index_valuation`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |
| `pe` | `pe` |
| `pb` | `pb` |

## `pro.index_weight()` — 指数成分权重

**对应方法**：`get_index_weight`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |
| `con_code` | `symbol` |
| `weight` | `weight` |

## `pro.index_member_all()` — 成分股分类

**对应方法**：`get_industry_classification`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `ts_code` | `symbol` |
| `industry_l1` / `industry_l2` / `industry_l3` | `industry_name` |
| `l1_code` / `l2_code` / `l3_code` | `industry_code` |

---

# 基金/ETF API

## `pro.fund_nav()` — 基金净值

**对应方法**：`get_etf_hist`, `get_fund_nav`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `nav_date` | `date` |
| `nav` | `nav` |
| `accum_div` | `acc_nav` |

## `pro.fund_portfolio()` — 基金持仓

**对应方法**：`get_fund_portfolio`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `ann_date` / `end_date` | `date` |

---

# 宏观 API

所有宏观方法（`get_cpi_data`, `get_ppi_data`, `get_pmi_index`, `get_m2_supply`, `get_gdp`, `get_gold_price`, `get_crude_oil`, `get_shibor_rate`, `get_social_financing`, `get_foreign_trade`, `get_currency_exchange_rate`）返回原始 Tushare 列名，仅 `trade_date` / `ann_date` / `end_date` 重命名为 `date`。

## `pro.sw_daily()` — 申万行业日线

**对应方法**：`get_industry_daily`

| Tushare 字段 | 标准字段 |
|-------------|----------|
| `trade_date` | `date` |

## `pro.block_trade()` — 大宗交易

**对应方法**：`get_block_deal_summary`

手动构建汇总统计，无直接字段映射。

---

# 附录：Tushare 特有单位修正

| 原始单位 | 标准单位 | 乘数 | 影响方法 |
|----------|----------|------|---------|
| 千元 | 元 | 1000 | `get_stock_daily` (amount) |
| 万元 | 元 | 10000 | `get_valuation` (market_cap) |
| 万元 | 元 | 10000 | `get_valuation` (circulating_market_cap) |
| 手 | 股 | 100 | 所有 volume 字段 |
| 手 | 股 | 100 | `pro_bar` 返回的 vol 列 |
| 万元(推测) | 元 | 10000 | `get_money_flow`（启发式修正，仅当列值远小于典型值时触发） |
