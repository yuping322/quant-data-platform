# BigQuant CLI 数据源字段映射大全

> **定位**：BigQuant CLI 数据源的字段映射参考。
> 通过 JS CLI 调用 BigQuant Notebook 环境获取数据。

---

# 通过 CLI 实现的方法

| adapter 方法 | CLI function_name |
|-------------|-------------------|
| `get_stock_daily` | `"get_stock_daily"` |
| `get_valuation` | `"get_valuation"` |
| `get_index_valuation` | `"get_index_valuation"` |
| `get_index_daily` | `"get_index_daily"` |
| `get_index_components` | `"get_index_components"` |
| `get_industry_list` | `"get_industry_list"` |
| `get_market_spot` | `"get_market_spot"` |
| `get_trading_calendar` | `"get_trading_calendar"` |
| `get_stock_info` | `"get_stock_info"` |
| `get_limit_up_pool` | `"get_limit_up_pool"` |
| `get_etf_hist` | 委托 `get_index_daily` |
| `get_convert_bond_hist` | 委托 `get_stock_daily` |

---

# 未实现的方法

所有其他标准 `AbstractDataSource` 方法均返回 `NotImplementedError`，包括：
- `get_stock_minute`, `get_call_auction`
- `get_financial`, `get_finance_indicators`, `get_dividend`
- `get_industry_daily`, `get_industry_classification`
- `get_bond_yield`, `get_money_flow`, `get_north_money`
- `get_analyst_forecast`, `get_shareholder_data`, `get_macro_indicator`
- 所有龙虎榜/大宗交易/公司事件/资金流向/宏观扩展/股东深度方法

---

# 参数映射

| 参数 | 标准值 | BigQuant CLI 值 |
|------|--------|----------------|
| `adjust` | `qfq` | `"qfq"` |
| `adjust` | `hfq` | `"hfq"` |
| `adjust` | `none` | `""` |
| `freq` | `5min` | `"5"` |
