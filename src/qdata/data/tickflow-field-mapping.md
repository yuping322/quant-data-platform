# TickFlow API 字段映射大全

> **定位**：TickFlow SDK 数据源原始字段 → 项目标准字段的统一映射表。
> TickFlow 返回英文 JSON 字段，字段名基本为标准英文名。

---

# 行情

## `tf.klines.get()` / `tf.klines.batch()` — 日 K 线

**对应方法**：`get_stock_daily`

| TickFlow 字段 | 标准字段 | 说明 |
|--------------|----------|------|
| `date` / `trade_date` | `date` | 交易日 |
| `open` | `open` | 开盘价 |
| `high` | `high` | 最高价 |
| `low` | `low` | 最低价 |
| `close` | `close` | 收盘价 |
| `volume` | `volume` | 成交量 |
| `amount` | `amount` | 成交额 |

## `tf.klines.intraday()` — 分钟 K 线

**对应方法**：`get_stock_minute`

列映射同上。频率映射见参数表。

---

# 估值与财务

## `tf.financials.metrics()` — 财务指标

### `get_valuation`

| TickFlow 字段 | 标准字段 |
|--------------|----------|
| `roe_diluted` | `roe_diluted` |
| `eps_basic` | `eps_basic` |

### `get_finance_indicators`

| TickFlow 字段 | 标准字段 |
|--------------|----------|
| `roe` | `roe` |
| `eps` | `eps` |
| `debt_to_asset_ratio` | `debt_to_asset_ratio` |
| `revenue_yoy` | `revenue_yoy` |
| `net_income_yoy` | `net_income_yoy` |

## `tf.financials.income()` / `balance_sheet()` / `cash_flow()` — 财务报表

**对应方法**：`get_financial`

返回 TickFlow SDK 原生财务报表字段，按 `table` 参数选择。

---

# 行情快照

## `tf.quotes.get()` — 实时行情

**对应方法**：`get_market_spot`

| TickFlow 字段 | 标准字段 |
|--------------|----------|
| `symbol` | `symbol` |
| `name` | `name` |
| `close` | `close` |
| `change_pct` | `change_pct` |
| `volume` | `volume` |
| `amount` | `amount` |
| `turnover_rate` | `turnover_rate` |

---

# 个股信息

## `tf.instruments.get()` — 股票信息

**对应方法**：`get_stock_info`

| TickFlow 字段 | 标准字段 |
|--------------|----------|
| `symbol` | `symbol` |
| `name` | `name` |
| `sector` | `industry` |
| `list_date` | `list_date` |

---

# 参数映射

| 参数 | 标准值 | TickFlow 值 |
|------|--------|-------------|
| `adjust` | `qfq` | `"forward"` |
| `adjust` | `hfq` | `"backward"` |
| `adjust` | `none` | `"none"` |
| `freq` | `5min` | `"5m"` |
| `freq` | `1min` | `"1m"` |
| `freq` | `15min` | `"15m"` |
