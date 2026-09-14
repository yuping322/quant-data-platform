# EastMoney (东方财富) API 字段映射大全

> **定位**：东方财富 API 原始字段 → 项目标准字段的统一映射表。
> `eastmoney_adapter.py` 通过 AKShare 库间接调用东方财富 API，但部分数据直接 HTTP 请求东方财富数据中心。

## 命名规范

同 AKShare：原始字段为**中文**，标准字段为英文 `snake_case`。

---

# 个股行情

## `ak.stock_zh_a_hist()` — 东方财富日 K 线

**对应方法**：`get_stock_daily`

| 东方财富中文列 | 标准字段 |
|---------------|----------|
| `日期` | `date` |
| `开盘` | `open` |
| `最高` | `high` |
| `最低` | `low` |
| `收盘` | `close` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `换手率` | `turnover_rate` |

## `ak.stock_zh_a_minute()` — 分钟 K 线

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

## `ak.stock_zh_a_tick_txjs()` — 集合竞价

**对应方法**：`get_call_auction`

| 东方财富中文列 | 标准字段 |
|---------------|----------|
| `时间` | `time` |
| `价格` | `price` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `买盘量` | `bid_volume` |
| `卖盘量` | `ask_volume` |

---

# 估值数据

## `ak.stock_value_em()` — 东方财富估值

**对应方法**：`get_valuation`

| 东方财富中文列 | 标准字段 |
|---------------|----------|
| `数据日期` | `date` |
| `总市值` | `market_cap` |
| `流通市值` | `circulating_market_cap` |
| `总股本` | `total_shares` |
| `流通股本` | `circulating_shares` |
| `PE(TTM)` | `pe_ratio` |
| `市净率` | `pb_ratio` |
| `PEG` | `peg_ratio` |
| `市现率` | `pcf_ratio` |
| `市销率` | `ps_ratio` |

---

# 财务数据

## `ak.stock_financial_report_sina()` — 新浪财报

**对应方法**：`get_financial`

> 此处通过新浪 API 获取财报，非直接东方财富 API。

### 利润表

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
| `投资收益` | `invest_income` |
| `营业外收入` | `non_operating_income` |
| `营业外支出` | `non_operating_expense` |
| `公允价值变动收益` | `fair_value_change_income` |
| `资产减值损失` | `asset_impairment_loss` |
| `少数股东损益` | `minority_interest` |

### 资产负债表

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
| `货币资金` | `cash_equivalents` |
| `固定资产` | `fixed_assets` |
| `无形资产` | `intangible_assets` |

### 现金流量表

| 新浪中文列 | 标准字段 |
|-----------|----------|
| `经营活动产生的现金流量净额` | `net_operating_cf` |
| `投资活动产生的现金流量净额` | `net_investing_cf` |
| `筹资活动产生的现金流量净额` | `net_financing_cf` |
| `现金及现金等价物净增加额` | `net_increase_cash` |

## `ak.stock_financial_analysis_indicator()` — 东方财富财务指标

**对应方法**：`get_finance_indicators`

| 东方财富中文列 | 标准字段 | 说明 |
|---------------|----------|------|
| `日期` / `REPORT_DATE` | `date` | 报告期 |
| `净资产收益率(%)` / `ROEJQ` | `roe` | ROE（/100 后为小数） |
| `总资产利润率(%)` / `ZZCJLL` | `roa` | ROA（/100 后为小数） |
| `销售毛利率(%)` / `XSMLL` | `gross_profit_margin` | 毛利率（/100 后为小数） |
| `销售净利率(%)` / `XSJLL` | `net_profit_margin` | 净利率（/100 后为小数） |
| `资产负债率(%)` / `ZCFZL` | `debt_to_asset` | 资产负债率（/100 后为小数） |
| `流动比率` / `LD` | `current_ratio` | 流动比率 |
| `速动比率` / `SD` | `quick_ratio` | 速动比率 |
| `总资产周转率(次)` / `TOAZZL` | `asset_turnover` | 总资产周转率 |
| `存货周转率(次)` / `CHZZL` | `inventory_turnover` | 存货周转率 |
| `应收账款周转率(次)` / `YSZKZZL` | `receivables_turnover` | 应收账款周转率 |
| `基本每股收益(元)` | `eps` | 基本每股收益 |
| `每股净资产(元)` | `bps` | 每股净资产 |
| `营业总收入(元)` | `revenue` | 营业收入 |
| `净利润(元)` | `net_profit` | 净利润 |

---

# 指数数据

## `ak.stock_zh_index_daily_em()` / `ak.stock_zh_index_daily()` — 指数日线

**对应方法**：`get_index_daily`

| 列 | 标准字段 |
|----|----------|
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

| 中文列 | 标准字段 |
|--------|----------|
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

---

# 行业数据

## `ak.stock_board_industry_index_ths()` — 同花顺行业日线

**对应方法**：`get_industry_daily`

| 列 | 标准字段 |
|----|----------|
| `date` / `日期` | `date` |
| `open` / `开盘` | `open` |
| `high` / `最高` | `high` |
| `low` / `最低` | `low` |
| `close` / `收盘` | `close` |
| `volume` / `成交量` | `volume` |
| `amount` / `成交额` | `amount` |
| `change_pct` / `涨跌幅` | `change_pct` |

---

# 资金流向

## `ak.stock_individual_fund_flow()` — 个股资金流

**对应方法**：`get_money_flow`

| 中文列 | 标准字段 |
|--------|----------|
| `日期` | `date` |
| `主力净流入-净额` | `net_inflow` |
| `主力净流入-净占比` | `net_inflow_ratio` |
| `小单净流入-净额` | `small_net_inflow` |
| `小单净流入-净占比` | `small_net_inflow_ratio` |
| `中单净流入-净额` | `medium_net_inflow` |
| `中单净流入-净占比` | `medium_net_inflow_ratio` |
| `大单净流入-净额` | `large_net_inflow` |
| `大单净流入-净占比` | `large_net_inflow_ratio` |
| `超大单净流入-净额` | `super_large_net_inflow` |
| `超大单净流入-净占比` | `super_large_net_inflow_ratio` |

## `ak.stock_hsgt_hist_em()` — 沪深港通

**对应方法**：`get_north_money`, `get_south_money`

| 中文列 | 标准字段 |
|--------|----------|
| `日期` | `date` |
| `当日净流入` / `当日成交净买额` | `net_inflow` |
| `当日买入额` / `买入成交额` | `buy_amount` |
| `当日卖出额` / `卖出成交额` | `sell_amount` |

## `ak.stock_hsgt_individual_em()` — 沪深港通个股持股

**对应方法**：`get_north_money_holdings`

| 中文列 | 标准字段 |
|--------|----------|
| `持股日期` / `日期` | `date` |
| `持股数量` | `hold_shares` |
| `持股市值` | `hold_amount` |
| `持股数量占A股百分比` / `持股比例` | `hold_ratio` |

---

# 事件数据

## `ak.stock_lhb_detail_em()` — 龙虎榜

**对应方法**：`get_dragon_tiger_list`

| 中文列 | 标准字段 |
|--------|----------|
| `代码` | `symbol` |
| `名称` | `name` |
| `收盘价` | `close` |
| `涨跌幅` | `change_pct` |
| `换手率` | `turnover_rate` |
| `成交额` | `amount` |
| `龙虎榜净买额` | `net_amount` |
| `龙虎榜买入额` | `buy_amount` |
| `龙虎榜卖出额` | `sell_amount` |
| `上榜原因` | `reason` |

## `ak.stock_zt_pool_em()` — 涨停股池

**对应方法**：`get_limit_up_pool`

| 中文列 | 标准字段 |
|--------|----------|
| `代码` | `symbol` |
| `名称` | `name` |
| `最新价` | `close` |
| `涨跌幅` | `change_pct` |
| `连板数` | `limit_count` |
| `封板资金` | `limit_amount` |
| `首次封板时间` | `first_limit_time` |
| `最后封板时间` | `last_limit_time` |

## `ak.stock_history_dividend_detail()` — 分红

**对应方法**：`get_dividend`

| 中文列 | 标准字段 |
|--------|----------|
| `除权除息日` / `分红日期` / `日期` | `date` |
| `派息` / `每股派息` / `现金股利` | `cash_dividend` |
| `送股` / `送股比例` | `stock_dividend` |
| `转增` / `转增比例` | `stock_split` |

---

# ETF 与基金

## `ak.fund_etf_hist_em()` — ETF 日线

**对应方法**：`get_etf_hist`

| 中文列 | 标准字段 |
|--------|----------|
| `日期` | `date` |
| `开盘` | `open` |
| `最高` | `high` |
| `最低` | `low` |
| `收盘` | `close` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `换手率` | `turnover_rate` |

## `ak.fund_etf_fund_info_em()` — 基金净值

**对应方法**：`get_fund_nav`

| 中文列 | 标准字段 |
|--------|----------|
| `净值日期` | `date` |
| `单位净值` | `nav` |
| `累计净值` | `acc_nav` |
| `日增长率` | `change_pct` |

---

# 股东数据

## 东方财富数据中心 HTTP 直接请求 — 前十大股东

**对应方法**：`get_top_shareholders`

| 东方财富 JSON 字段 | 标准字段 |
|-------------------|----------|
| `END_DATE` | `report_date` |
| `HOLDER_NAME` | `shareholder_name` |
| `HOLD_NUM` | `holding_shares` |
| `HOLD_NUM_RATIO` | `holding_ratio` |
| `HOLDER_MARKET_CAP` | `hold_amount` |
| `SHARES_TYPE` | `shareholder_type` |
| `HOLDER_RANK` | `rank` |
| `HOLD_NUM_CHANGE` | `change` |

## `ak.stock_gdfx_free_top_10_em()` — 前十大流通股东

**对应方法**：`get_top10_float_shareholders`

| 中文列 | 标准字段 |
|--------|----------|
| `截止日期` | `date` |
| `股东名称` | `shareholder_name` |
| `持股数量` | `hold_shares` |
| `持股比例` | `hold_ratio` |
| `持股市值` | `hold_amount` |
| `流通股东类型` | `shareholder_type` |
