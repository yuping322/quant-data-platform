# eFinance API 字段映射大全

> **定位**：eFinance 数据源原始字段 → 项目标准字段的统一映射表。
> eFinance 返回中文列名，需映射为英文标准字段。

---

# 个股行情

## `ef.stock.get_quote_history()` — 日 K 线

**对应方法**：`get_stock_daily`

| eFinance 中文列 | 标准字段 |
|----------------|----------|
| `日期` | `date` |
| `开盘` | `open` |
| `最高` | `high` |
| `最低` | `low` |
| `收盘` | `close` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `振幅` | `amplitude` |
| `涨跌幅` | `change_pct` |
| `涨跌额` | `change` |
| `换手率` | `turnover_rate` |

## `ef.stock.get_quote_history()` — 分钟 K 线

**对应方法**：`get_stock_minute`

| eFinance 中文列 | 标准字段 |
|----------------|----------|
| `日期` | `date` |
| `开盘` | `open` |
| `最高` | `high` |
| `最低` | `low` |
| `收盘` | `close` |
| `成交量` | `volume` |
| `成交额` | `amount` |

## `ef.stock.get_quote_history(is_index=True)` — 指数日线

**对应方法**：`get_index_daily`

列映射同 `get_stock_daily`。

## `ef.stock.get_realtime_quotes()` — 行情快照

**对应方法**：`get_market_spot`

| eFinance 中文列 | 标准字段 |
|----------------|----------|
| `股票代码` | `symbol` |
| `股票名称` | `name` |
| `最新价` | `close` |
| `涨跌幅` | `change_pct` |
| `成交量` | `volume` |
| `成交额` | `amount` |
| `总市值` | `market_cap` |
| `动态市盈率` | `pe_ratio` |
| `换手率` | `turnover_rate` |

---

# 未实现的方法

eFinance 适配器未实现以下方法（均返回 `NotImplementedError`）：

- `get_valuation`
- `get_financial`
- `get_finance_indicators`
- `get_dividend`
- `get_industry_daily`
- `get_industry_list`
- `get_etf_hist`
- `get_fund_nav`
- 所有宏观/龙虎榜/涨停/股东深度等方法

---

# 参数映射

| 参数 | 标准值 | eFinance 值 |
|------|--------|-------------|
| `adjust` | `qfq` | `1` (int) |
| `adjust` | `hfq` | `2` (int) |
| `adjust` | `none` | `0` (int) |
| `freq` | `1min` | `1` (int) |
| `freq` | `5min` | `5` (int) |
| `freq` | `15min` | `15` (int) |
| `freq` | `30min` | `30` (int) |
| `freq` | `60min` | `60` (int) |
