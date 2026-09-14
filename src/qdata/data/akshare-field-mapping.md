# AKShare API 字段映射大全

> **定位**：AKShare API 原始字段 → 项目标准字段的统一映射表。
> AKShare 返回的列名是**中文**（东方财富/新浪等数据源的原始中文名），需要映射为英文标准名。

## 命名规范

| 维度 | 规范 | 示例 |
|------|------|------|
| 原始字段 | 保留 AKShare 返回的原始中文名 | `"开盘"`, `"最新价"`, `"涨跌幅"` |
| 标准字段 | 统一 `snake_case` | `open`, `close`, `change_pct` |
| date 列 | 统一保留 `"date"` | `date` |
| symbol 列 | 统一保留 `"symbol"` | `symbol` |
| 金额单位 | 统一为元 | |
| 比率 | 统一为小数（0.05 = 5%） | |

## 单位修正

| 修正 | 说明 |
|------|------|
| 腾讯 API 量价修正 | `amount` 列实际是成交量（手），重映射后 `amount = volume × 100 × close` |
| 百分比 → 小数 | 仅 `get_finance_indicators` 中 `roe/roa/gross_profit_margin/net_profit_margin/debt_to_asset` 除以 100 |
| 汇率修正 | 中行外汇牌价 `/ 100.0`（每100外币兑人民币） |

---

# 个股行情

## `ak.stock_zh_a_hist()` — 东方财富日 K 线

**对应方法**：`get_stock_daily`（EM 回退链第一条）

| AKShare 中文列 | 标准字段 | 说明 |
|---------------|----------|------|
| `日期` | `date` | 交易日 |
| `开盘` | `open` | 开盘价 |
| `最高` | `high` | 最高价 |
| `最低` | `low` | 最低价 |
| `收盘` | `close` | 收盘价 |
| `成交量` | `volume` | 成交量 |
| `成交额` | `amount` | 成交额 |
| `换手率` | `turnover_rate` | 换手率（小数） |

## `ak.stock_zh_a_hist_tx()` — 腾讯日 K 线（回退链第二条）

| AKShare 列 | 标准字段 | 说明 |
|-----------|----------|------|
| `date` | `date` | 交易日 |
| `open` | `open` | 开盘价 |
| `high` | `high` | 最高价 |
| `low` | `low` | 最低价 |
| `close` | `close` | 收盘价 |
| `amount` | `volume` | **注意：腾讯的 amount 实际是成交量（手）** |

> 量价修正：`amount = volume * 100 * close`

## `ak.stock_zh_a_daily()` — 新浪日 K 线（回退链第三条）

| AKShare 列 | 标准字段 |
|-----------|----------|
| `date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |

## `ak.stock_zh_a_minute()` — 腾讯分钟 K 线

**对应方法**：`get_stock_minute`

| AKShare 列 | 标准字段 |
|-----------|----------|
| `day` | `date` |
| `open` | `open` |
| `close` | `close` |
| `high` | `high` |
| `low` | `low` |
| `volume` | `volume` |
| `amount` | `amount` |

---

# 估值数据

## `ak.stock_value_em()` — 东方财富估值

**对应方法**：`get_valuation`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `数据日期` | `date` |
| `当日收盘价` | `close` |
| `当日涨跌幅` | `change_pct` |
| `总市值` | `market_cap` |
| `流通市值` | `circulating_market_cap` |
| `总股本` | `total_shares` |
| `流通股本` | `circulating_shares` |
| `PE(TTM)` | `pe_ratio` |
| `PE(静)` | `pe_ratio_static` |
| `市净率` | `pb_ratio` |
| `PEG值` | `peg_ratio` |
| `市现率` | `pcf_ratio` |
| `市销率` | `ps_ratio` |

---

# 财务数据

## `ak.stock_profit_sheet_by_report_em()`, `ak.stock_balance_sheet_by_report_em()`, `ak.stock_cash_flow_sheet_by_report_em()` — 东方财富三大报表

**对应方法**：`get_financial`

### 利润表（`table="income"`）

| 新浪中文列 | 标准字段 |
|-----------|----------|
| `净利润` | `net_profit` |
| `归属于母公司股东的净利润` | `net_profit_parent` |
| `营业总收入` | `total_revenue` |
| `营业收入` | `operating_revenue` |
| `利润总额` | `total_profit` |
| `营业利润` | `operating_profit` |
| `营业成本` | `operating_cost` |
| `营业总成本` | `total_operating_cost` |
| `销售费用` | `sale_expense` |
| `管理费用` | `admin_expense` |
| `财务费用` | `financial_expense` |
| `研发费用` | `research_expense` |
| `基本每股收益` | `eps` |
| `稀释每股收益` | `diluted_eps` |
| `所得税费用` | `income_tax_expense` |
| `扣除非经常性损益后的净利润` | `adjusted_net_profit` |
| `投资收益` | `invest_income` |
| `营业外收入` | `non_operating_income` |
| `营业外支出` | `non_operating_expense` |
| `公允价值变动收益` | `fair_value_change_income` |
| `资产减值损失` | `asset_impairment_loss` |
| `少数股东损益` | `minority_interest` |

### 资产负债表（`table="balance"`）

| 新浪中文列 | 标准字段 |
|-----------|----------|
| `资产总计` | `total_assets` |
| `负债合计` | `total_liabilities` |
| `所有者权益(或股东权益)合计` | `total_equity` |
| `归属于母公司股东权益合计` | `equity_parent` |
| `流动资产合计` | `current_assets` |
| `非流动资产合计` | `non_current_assets` |
| `流动负债合计` | `current_liabilities` |
| `非流动负债合计` | `non_current_liabilities` |
| `存货` | `inventory` |
| `应收账款` | `accounts_receivable` |
| `应付账款` | `accounts_payable` |
| `预付款项` | `prepayments` |
| `货币资金` | `cash_equivalents` |
| `固定资产` | `fixed_assets` |
| `无形资产` | `intangible_assets` |
| `资本公积金` | `capital_reserve` |
| `未分配利润` | `undistributed_profit` |
| `短期借款` | `short_term_loan` |
| `长期借款` | `long_term_debt` |

### 现金流量表（`table="cashflow"`）

| 新浪中文列 | 标准字段 |
|-----------|----------|
| `经营活动产生的现金流量净额` | `operating_cf` |
| `投资活动产生的现金流量净额` | `investing_cf` |
| `筹资活动产生的现金流量净额` | `financing_cf` |
| `现金及现金等价物净增加额` | `net_increase_cash` |
| `销售商品、提供劳务收到的现金` | `goods_service_cash` |
| `支付给职工以及为职工支付的现金` | `employee_cash` |
| `支付的各项税费` | `tax_cash` |

## `ak.stock_financial_analysis_indicator_em()` — 东方财富财务指标

**对应方法**：`get_finance_indicators`

| AKShare 中文列 | 标准字段 | 说明 |
|---------------|----------|------|
| `REPORT_DATE` | `date` | 报告期 |
| `ROEJQ` | `roe` | ROE（/100 后为小数） |
| `ZZCJLL` | `roa` | ROA（/100 后为小数） |
| `XSMLL` | `gross_profit_margin` | 毛利率（/100 后为小数） |
| `XSJLL` | `net_profit_margin` | 净利率（/100 后为小数） |
| `ZCFZL` | `debt_to_asset` | 资产负债率（/100 后为小数） |
| `LD` | `current_ratio` | 流动比率 |
| `SD` | `quick_ratio` | 速动比率 |
| `TOAZZL` | `asset_turnover` | 总资产周转率 |
| `CHZZL` | `inventory_turnover` | 存货周转率 |
| `YSZKZZL` | `receivables_turnover` | 应收账款周转率 |
| `EPSJB` / `基本每股收益` | `eps` | 基本每股收益 |
| `EPSKCJB` | `eps_kc` | 扣非每股收益 |
| `BPS` | `bps` | 每股净资产 |
| `OPERATE_INCOME` / `营业总收入` | `revenue` | 营业收入 |
| `NET_PROFIT` / `净利润` / `JLR` | `net_profit` | 净利润 |

---

# 指数数据

## `ak.stock_zh_index_daily_em()` / `ak.stock_zh_index_daily()` — 指数日线

**对应方法**：`get_index_daily`

| AKShare 列 | 标准字段 |
|-----------|----------|
| `date` / `日期` | `date` |
| `开盘` | `open` |
| `最高` | `high` |
| `最低` | `low` |
| `收盘` | `close` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `涨跌幅` | `change_pct` |

## `ak.stock_zh_index_spot_em()` — 指数实时行情

**对应方法**：`get_index_spot`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `代码` | `symbol` |
| `名称` | `name` |
| `最新价` | `close` |
| `涨跌额` | `change` |
| `涨跌幅` | `change_pct` |
| `今开` | `open` |
| `昨收` | `prev_close` |
| `最高` | `high` |
| `最低` | `low` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `振幅` | `amplitude` |

## `ak.index_zh_a_hist_min_em()` — 指数分钟线

**对应方法**：`get_index_minute`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `时间` | `date` |
| `开盘` | `open` |
| `收盘` | `close` |
| `最高` | `high` |
| `最低` | `low` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `均价` | `avg_price` |

## `ak.stock_zh_a_spot()` — 全市场行情快照

**对应方法**：`get_market_spot`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `代码` | `symbol` |
| `名称` | `name` |
| `最新价` | `close` |
| `涨跌幅` | `change_pct` |
| `涨跌额` | `change` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `振幅` | `amplitude` |
| `最高` | `high` |
| `最低` | `low` |
| `今开` | `open` |
| `昨收` | `prev_close` |
| `量比` | `volume_ratio` |
| `换手率` | `turnover_rate` |
| `市盈率-动态` | `pe_ratio` |
| `市净率` | `pb_ratio` |
| `总市值` | `market_cap` |
| `流通市值` | `circulating_market_cap` |
| `涨速` | `speed` |
| `5分钟涨跌` | `change_5min` |
| `60日涨跌幅` | `change_60d` |
| `年初至今涨跌幅` | `change_ytd` |

---

# 行业/概念数据

## `ak.stock_board_industry_index_ths()` — 行业日线（同花顺）

**对应方法**：`get_industry_daily`

| AKShare 列 | 标准字段 |
|-----------|----------|
| `date` / `日期` | `date` |
| `open` / `开盘` | `open` |
| `high` / `最高` | `high` |
| `low` / `最低` | `low` |
| `close` / `收盘` | `close` |
| `volume` / `成交量` | `volume` |
| `amount` / `成交额` | `amount` |
| `change_pct` / `涨跌幅` | `change_pct` |

## `ak.stock_profile_cninfo()` — 公司概况

**对应方法**：`get_stock_info`, `get_industry_classification`

返回原始数据，按列名包含的关键字自动提取。

---

# 资金流向

## `ak.stock_individual_fund_flow()` — 个股资金流

**对应方法**：`get_money_flow`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `日期` | `date` |
| `主力净流入-净额` | `net_inflow` |
| `主力净流入-净占比` | `net_inflow_pct` |
| `小单净流入-净额` | `net_inflow_small` |
| `小单净流入-净占比` | `net_inflow_small_pct` |
| `中单净流入-净额` | `net_inflow_medium` |
| `中单净流入-净占比` | `net_inflow_medium_pct` |
| `大单净流入-净额` | `net_inflow_large` |
| `大单净流入-净占比` | `net_inflow_large_pct` |
| `超大单净流入-净额` | `net_inflow_super` |
| `超大单净流入-净占比` | `net_inflow_super_pct` |

> ⚠️ 代码仅保留 date、net_inflow、net_inflow_* 字段，丢弃所有 `*_pct`/ratio 列

## `ak.stock_hsgt_hist_em()` — 沪深港通资金

**对应方法**：`get_north_money`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `日期` | `date` |
| `当日净流入` / `当日成交净买额` | `net_inflow` |
| `当日买入额` / `买入成交额` | `buy_amount` |
| `当日卖出额` / `卖出成交额` | `sell_amount` |

## `ak.stock_hsgt_individual_em()` — 沪深港通个股持股

**对应方法**：`get_north_money_holdings`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `持股日期` / `日期` | `date` |
| `当日收盘价` | `close` |
| `当日涨跌幅` | `change_pct` |
| `持股数量` | `hold_shares` |
| `持股市值` | `hold_amount` |
| `持股数量占A股百分比` / `持股比例` | `hold_ratio` |

---

# 事件数据

## `ak.stock_lhb_detail_em()` — 龙虎榜

**对应方法**：`get_dragon_tiger_list`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `代码` | `code` |
| `名称` | `name` |
| `最新价` | `close` |
| `涨跌幅` | `change_pct` |
| `换手率` | `turnover_rate` |
| `成交额` | `amount` |
| `龙虎榜净买额` | `net_inflow` |
| `买入额` | `buy_amount` |
| `卖出额` | `sell_amount` |
| `上榜原因` | `reason` |

## `ak.stock_lhb_stock_detail_em()` — 龙虎榜个股明细

**对应方法**：`get_dragon_tiger_summary`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `交易营业部名称` | `broker` |
| `买入金额` | `buy_amount` |
| `卖出金额` | `sell_amount` |
| `净额` | `net_amount` |

## `ak.stock_history_dividend_detail()` — 分红

**对应方法**：`get_dividend`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `除权除息日` / `分红日期` / `日期` | `date` |
| `派息` / `每股派息` / `现金股利` | `cash_dividend` |
| `送股` / `送股比例` | `stock_dividend` |
| `转增` / `转增比例` | `stock_split` |

## `ak.stock_margin_detail_sse()`, `ak.stock_margin_detail_szse()` — 融资融券

**对应方法**：`get_margin_trading`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `信用交易日期` / `日期` | `date` |
| `标的证券代码` / `证券代码` | `symbol` |
| `融资余额` | `margin_balance` |
| `融资买入额` | `margin_buy` |
| `融资偿还额` | `margin_repay` |
| `融券余量` | `short_balance` |
| `融券卖出量` | `short_sell` |

## `ak.stock_zh_a_gdhs_detail_em()` — 股东人数

**对应方法**：`get_shareholder_data`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `股东户数统计截止日` | `date` |
| `股东户数公告日期` | `announce_date` |
| `代码` | `symbol` |
| `股东户数-本次` | `num_shareholders` |
| `股东户数-上次` | `num_shareholders_prev` |
| `股东户数-增减比例` | `num_shareholders_change_pct` |
| `户均持股市值` | `avg_hold_value` |
| `户均持股数量` | `avg_hold_shares` |
| `总市值` | `market_cap` |
| `总股本` | `total_shares` |

## `ak.stock_zt_pool_em()` — 涨停股池

**对应方法**：`get_limit_up_pool`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `代码` | `symbol` |
| `名称` | `name` |
| `最新价` | `close` |
| `涨跌幅` | `change_pct` |
| `连板数` | `limit_count` |
| `封板资金` | `limit_amount` |
| `首次封板时间` | `first_limit_time` |
| `最后封板时间` | `last_limit_time` |

---

# ETF 与基金

## `ak.fund_etf_hist_em()` — ETF 日线

**对应方法**：`get_etf_hist`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `日期` | `date` |
| `开盘` | `open` |
| `最高` | `high` |
| `最低` | `low` |
| `收盘` | `close` |
| `成交量` | `volume` |
| `成交额` | `amount` |

## `ak.fund_etf_fund_info_em()` — 基金净值

**对应方法**：`get_fund_nav`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `净值日期` | `date` |
| `单位净值` | `nav` |
| `累计净值` | `acc_nav` |
| `日增长率` | `change_pct` |

---

# 宏观数据

## `ak.macro_china_cpi()` — CPI

**对应方法**：`get_cpi_data`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `月份` | `date` |
| `全国-当月` | `cpi_level` |
| `全国-同比增长` | `cpi_yoy` |
| `全国-环比增长` | `cpi_mom` |

## `ak.macro_china_ppi()` — PPI

**对应方法**：`get_ppi_data`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `月份` | `date` |
| `当月同比增长` | `ppi_yoy` |
| `当月` / `今月` | `ppi_mom` |

## `ak.macro_china_pmi()` — PMI

**对应方法**：`get_pmi_index`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `月份` | `date` |
| `统计数据` | `pmi` |

## `ak.macro_china_money_supply()` — 货币供应

**对应方法**：`get_m2_supply`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `月份` | `date` |
| `M2(亿元)` | `m2` |
| `M1(亿元)` | `m1` |
| `M0(亿元)` | `m0` |

## `ak.macro_china_gdp()` — GDP

**对应方法**：`get_gdp`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `季度` | `date` |
| `绝对值(亿元)` | `gdp` |
| `同比增长` | `gdp_yoy` |

## `ak.macro_china_shibor_all()` — Shibor

**对应方法**：`get_shibor_rate`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `日期` | `date` |
| `O/N-定价` | `shibor_overnight` |
| `1W-定价` | `shibor_1w` |
| `1M-定价` | `shibor_1m` |
| `3M-定价` | `shibor_3m` |
| `6M-定价` | `shibor_6m` |
| `1Y-定价` | `shibor_1y` |

## `ak.macro_china_foreign_exchange_rate()` — 汇率

**对应方法**：`get_currency_exchange_rate`

| AKShare 列 | 标准字段 |
|-----------|----------|
| 按货币代码和价格类型动态匹配 | `usd_cny` 等 |

> 汇率修正：中行中间价 `/ 100.0`（每100外币兑人民币）

## `ak.bond_zh_us_rate()` — 国债收益率

**对应方法**：`get_bond_yield`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `日期` | `date` |
| `中国国债收益率1年` | `yield_cn_1y` |
| `中国国债收益率5年` | `yield_cn_5y` |
| `中国国债收益率10年` | `yield_cn_10y` |
| `中国国债收益率30年` | `yield_cn_30y` |
| `中国国债收益率10年-2年` | `yield_cn_spread_10_2` |
| `美国国债收益率2年` | `yield_us_2y` |
| `美国国债收益率5年` | `yield_us_5y` |
| `美国国债收益率10年` | `yield_us_10y` |
| `美国国债收益率30年` | `yield_us_30y` |
| `美国国债收益率10年-2年` | `yield_us_spread_10_2` |

---

# 股东数据

## `ak.stock_gdfx_top_10_em()` — 前十大股东

**对应方法**：`get_top_shareholders`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `更新日期` | `date` |
| `股东名称` | `shareholder_name` |
| `持股数` | `hold_shares` |
| `持股比例` | `hold_ratio` |
| `增减` | `hold_change` |

## `ak.stock_fund_stock_holder()` — 机构持股

**对应方法**：`get_institution_holdings`

| AKShare 中文列 | 标准字段 |
|---------------|----------|
| `报告期` / `截止日期` | `date` |
| `机构数` | `inst_count` |
| `机构持股比例` | `inst_hold_ratio` |
| `机构持股数量` | `inst_hold_shares` |
