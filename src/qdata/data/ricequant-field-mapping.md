# RiceQuant (米筐) CLI 数据源字段映射大全

> **定位**：RiceQuant CLI 数据源的字段映射参考。
> 通过 JS CLI 调用米筐 Notebook 环境获取数据，实际字段由 JS CLI 脚本返回。
> 此文档列出 CLI 调用的约定方法及其预期字段。

---

# 通过 CLI 实现的方法

所有方法通过 `node ricequant_data_cli.js {function_name} '{json_params}'` 调用。

| adapter 方法 | CLI function_name | 说明 |
|-------------|-------------------|------|
| `get_stock_daily` | `"get_stock_daily"` | 日 K 线 |
| `get_valuation` | `"get_valuation"` | 估值数据 |
| `get_financial` | `"get_financial"` | 财务报表 |
| `get_finance_indicators` | `"get_finance_indicators"` | 财务指标 |
| `get_index_daily` | `"get_index_daily"` | 指数日线 |
| `get_index_components` | `"get_index_components"` | 指数成分股 |
| `get_industry_list` | `"get_industry_list"` | 行业列表 |
| `get_industry_classification` | `"get_industry_classification"` | 行业分类 |
| `get_market_spot` | `"get_market_spot"` | 行情快照 |
| `get_trading_calendar` | `"get_trading_calendar"` | 交易日历 |
| `get_stock_info` | `"get_stock_info"` | 股票信息 |
| `get_dragon_tiger_list` | `"get_dragon_tiger_list"` | 龙虎榜 |
| `get_limit_up_pool` | `"get_limit_up_pool"` | 涨停股池 |
| `get_concept_list` | `"get_concept_list"` | 概念板块列表 |
| `get_concept_constituents` | `"get_concept_constituents"` | 概念板块成分股 |
| `get_stock_industry` | `"get_stock_industry"` | 个股行业 |
| `get_st_stocks` | `"get_st_stocks"` | ST 股票列表 |
| `get_etf_list` | `"get_etf_list"` | ETF 列表 |
| `get_convert_bond_list` | `"get_convert_bond_list"` | 可转债列表 |
| `get_etf_hist` | 委托 `get_index_daily` | ETF 日线（复用指数方法） |
| `get_convert_bond_hist` | 委托 `get_stock_daily` | 可转债日线（复用个股方法） |

---

# CLI 返回 JSON 规范

CLI 脚本返回 JSON 对象。列映射由 CLI 脚本内部定义，adapter 层透传。

建议的 CLI 输出格式：

```json
{
  "code": 0,
  "message": "success",
  "data": [
    {"date": "2024-01-15", "open": 10.0, "high": 11.0, ...}
  ]
}
```

---

# 未实现的方法

| 方法 | 备注 |
|------|------|
| `get_stock_minute` | NotImplementedError |
| `get_call_auction` | NotImplementedError |
| `get_index_valuation` | NotImplementedError |
| `get_dividend` | NotImplementedError |
| `get_industry_daily` | NotImplementedError |
| `get_bond_yield` | NotImplementedError |
| `get_money_flow` | NotImplementedError |
| `get_north_money` | NotImplementedError |
| `get_analyst_forecast` | NotImplementedError |
| `get_shareholder_data` | NotImplementedError |
| `get_macro_indicator` | NotImplementedError |
| `get_ah_premium` | NotImplementedError |
| `get_margin_trading` | NotImplementedError |
| 龙虎榜明细/大宗交易/公司事件/宏观扩展 | NotImplementedError |

---

# 参数映射

| 参数 | 标准值 | RiceQuant 值 |
|------|--------|-------------|
| `adjust` | `qfq` | `"pre"` |
| `adjust` | `hfq` | `"post"` |
| `adjust` | `none` | `"none"` |
| `freq` | `5min` | `"5m"` |
