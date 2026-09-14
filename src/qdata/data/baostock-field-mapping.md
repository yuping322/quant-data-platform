# BaoStock API 字段映射大全

> **定位**：BaoStock API 原始字段 → 项目标准字段的统一映射表。
> BaoStock 的字段名为英文驼峰格式（如 `peTTM`, `roeAvg`），需要映射为 `snake_case`。

---

# 个股行情

## `query_history_k_data_plus()` — 日 K 线

**对应方法**：`get_stock_daily`

| BaoStock 字段 | 标准字段 | 说明 |
|--------------|----------|------|
| `date` | `date` | 交易日（指数） |
| `open` | `open` | 开盘价 |
| `high` | `high` | 最高价 |
| `low` | `low` | 最低价 |
| `close` | `close` | 收盘价 |
| `volume` | `volume` | 成交量 |
| `amount` | `amount` | 成交额 |
| `turn` | `turnover_rate` | 换手率 |

## `query_history_k_data_plus()` — 分钟 K 线

**对应方法**：`get_stock_minute`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |

---

# 估值数据

## `query_history_k_data_plus()` — 估值

**对应方法**：`get_valuation`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `date` | `date` |
| `peTTM` | `pe_ratio` |
| `psTTM` | `ps_ratio` |

> 注意：BaoStock 只提供 PE 和 PS，不提供 PB（填充 `nan`）。

---

# 财务数据

## `query_profit_data()` — 利润表

**对应方法**：`get_financial(table="income")`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `roeAvg` | `roe` |
| `npMargin` | `net_profit_margin` |
| `gpMargin` | `gross_profit_margin` |
| `netProfit` | `net_profit` |
| `epsTTM` | `eps` |
| `revenue` | `operating_revenue` |
| `operateProfit` | `operating_profit` |
| `totalProfit` | `total_profit` |
| `nprofit` | `net_profit_parent` |

> 注意：BaoStock 的 `query_balance_data()` 和 `query_cash_flow_data()` 未在该 adapter 中用于 `get_financial`（抛出 `NotImplementedError`）。

## 财务指标（多 API 合并）

**对应方法**：`get_finance_indicators`

### 盈利数据（`query_profit_data()`）

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `roeAvg` | `roe` |
| `npMargin` | `net_profit_margin` |
| `gpMargin` | `gross_profit_margin` |

### 经营数据（`query_operation_data()`）

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `NRTurnDays` | `receivables_turnover_days` |
| `INVTurnDays` | `inventory_turnover_days` |
| `NRTurnRatio` | `receivables_turnover` |
| `INVTurnRatio` | `inventory_turnover` |
| `AssetTurnRatio` | `asset_turnover` |

### 杜邦数据（`query_dupont_data()`）

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `dupontROE` | `roe` |
| `dupontAssetTurn` | `asset_turnover` |

### 资产负债表（`query_balance_data()`）

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `currentRatio` | `current_ratio` |
| `quickRatio` | `quick_ratio` |
| `cashRatio` | `cash_ratio` |
| `liabilityToAsset` | `debt_to_asset` |
| `assetToEquity` | `asset_to_equity` |

### 现金流量表（`query_cash_flow_data()`）

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `CAToAsset` | `cash_to_asset` |
| `NCAToAsset` | `net_current_asset_to_asset` |
| `tangibleAssetToAsset` | `tangible_asset_to_asset` |
| `ebitToInterest` | `ebit_to_interest` |
| `CFOToOR` | `cash_flow_to_revenue` |
| `CFOToNP` | `cash_flow_to_net_profit` |
| `CFOToGr` | `cash_flow_to_gross_profit` |

---

# 分红

## `query_dividend_data()` — 分红

**对应方法**：`get_dividend`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `dividCashPsBeforeTax` | `cash_dividend` |
| `dividStocksPs` | `stock_dividend` |
| `dividCashStock` | `stock_split` |
| `dividOperateDate` | `ex_date` |

---

# 指数

## `query_history_k_data_plus()` — 指数日线

**对应方法**：`get_index_daily`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `date` | `date` |
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |

---

# 业绩预告

## `query_forecast_report()` — 业绩预告

**对应方法**：`get_performance_forecast`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `profitForcastExpPubDate` | `pub_date` |
| `profitForcastExpStatDate` | `stat_date` |
| `profitForcastType` | `forecast_type` |
| `profitForcastAbstract` | `abstract` |
| `profitForcastChgPctUp` | `change_pct_up` |
| `profitForcastChgPctDwn` | `change_pct_down` |

## `query_performance_express_report()` — 业绩快报

**对应方法**：`get_performance_express`

| BaoStock 字段 | 标准字段 |
|--------------|----------|
| `performanceExpPubDate` | `pub_date` |
| `performanceExpStatDate` | `stat_date` |
| `performanceExpUpdateDate` | `update_date` |
| `performanceExpressTotalAsset` | `total_asset` |
| `performanceExpressNetAsset` | `net_asset` |
| `performanceExpressEPSChgPct` | `eps_change_pct` |
| `performanceExpressROEWa` | `roe` |
| `performanceExpressEPSDiluted` | `eps_diluted` |
| `performanceExpressGRYOY` | `revenue_yoy` |
| `performanceExpressOPYOY` | `operating_profit_yoy` |

---

# 参数映射

| 参数 | 标准值 | BaoStock 值 |
|------|--------|-------------|
| `adjust` | `qfq` | `"2"` |
| `adjust` | `hfq` | `"1"` |
| `adjust` | `none` | `"3"` |
| `freq` | `1min` | `"1"` |
| `freq` | `5min` | `"5"` |
| `freq` | `15min` | `"15"` |
| `freq` | `30min` | `"30"` |
| `freq` | `60min` | `"60"` |
