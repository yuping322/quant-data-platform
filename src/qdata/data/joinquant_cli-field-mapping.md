# JoinQuant CLI 数据源字段映射大全

> **定位**：JoinQuant (聚宽) CLI 数据源的字段映射参考。
> 通过 JS CLI 调用聚宽 Notebook 环境获取数据。这是所有 CLI 适配器中覆盖最全面的。

---

# 通过 CLI 实现的方法

| adapter 方法 | CLI function_name |
|-------------|-------------------|
| `get_stock_daily` | `"get_stock_daily"` / `"get_stock_daily_batch"` |
| `get_stock_minute` | `"get_stock_minute"` |
| `get_valuation` | `"get_valuation"` |
| `get_index_valuation` | `"get_index_valuation"` |
| `get_financial` | `"get_financial"` |
| `get_finance_indicators` | `"get_finance_indicators"` |
| `get_dividend` | `"get_dividend"` |
| `get_index_daily` | `"get_index_daily"` |
| `get_index_components` | `"get_index_components"` |
| `get_industry_list` | `"get_industry_list"` |
| `get_industry_classification` | `"get_industry_classification"` |
| `get_market_spot` | `"get_market_spot"` |
| `get_money_flow` | `"get_money_flow"` |
| `get_analyst_forecast` | `"get_analyst_forecast"` |
| `get_shareholder_data` | `"get_shareholder_data"` |
| `get_trading_calendar` | `"get_trading_calendar"` |
| `get_stock_info` | `"get_stock_info"` |
| `get_dragon_tiger_list` | `"get_dragon_tiger_list"` |
| `get_limit_up_pool` | `"get_limit_up_pool"` |
| `get_restricted_release` | `"get_restricted_release"` |
| `get_concept_list` | `"get_concept_list"` |
| `get_concept_constituents` | `"get_concept_constituents"` |
| `get_stock_industry` | `"get_stock_industry"` |
| `get_st_stocks` | `"get_st_stocks"` |
| `get_etf_list` | `"get_etf_list"` |
| `get_etf_hist` | `"get_etf_hist"` |
| `get_convert_bond_list` | `"get_convert_bond_list"` |
| `get_convert_bond_hist` | `"get_convert_bond_hist"` |

⚠️ `get_stock_daily_batch` 在批量 symbol 时返回空 DataFrame，代码中存在 bug。

---

# 未实现的方法

| 方法 | 备注 |
|------|------|
| `get_call_auction` | NotImplementedError |
| `get_industry_daily` | NotImplementedError |
| `get_bond_yield` / `get_north_money` / `get_macro_indicator` / `get_ah_premium` / `get_margin_trading` | NotImplementedError |
| 龙虎榜明细/大宗交易/公司事件（除解禁）/宏观扩展/股东深度 | NotImplementedError |

---

# 参数映射

| 参数 | 标准值 | JoinQuant CLI 值 |
|------|--------|-----------------|
| `adjust` | `qfq` | `"pre"` |
| `adjust` | `hfq` | `"post"` |
| `adjust` | `none` | `"none"` |
| `freq` | `5min` | `"5m"` |
