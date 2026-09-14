# Mootdx API 字段映射大全

> **定位**：Mootdx (通达信协议) 数据源原始字段 → 项目标准字段的统一映射表。
> Mootdx 直连通达信行情服务器，字段名为英文，成交量为手（需转换为股）。

---

# 通用

## 内部辅助 `_barchart_to_df()`

Mootdx 所有 K 线方法统一通过此方法处理列映射：

| Mootdx 字段 | 标准字段 |
|-------------|----------|
| `open` | `open` |
| `high` | `high` |
| `low` | `low` |
| `close` | `close` |
| `volume` | `volume` |
| `amount` | `amount` |
| `vol` | `volume`（若 `volume` 不存在时重命名） |

> 注意：Mootdx 返回的 `volume` 单位为**股**（不需要单位转换）。

# 行情

## `client.bars(frequency=9)` — 日 K 线

**对应方法**：`get_stock_daily`

列映射见通用 `_barchart_to_df()` 表。

## `client.bars(frequency=tdx_freq)` — 分钟 K 线

**对应方法**：`get_stock_minute`

列映射同上。`tdx_freq` 见频率映射表。

## `client.index(frequency=9)` — 指数日线

**对应方法**：`get_index_daily`

列映射同上。

---

# 高频交易数据

## `client.transactions()` / `client.transaction()` — 逐笔成交

**对应方法**：`get_realtime_ticks()`, `poll_transactions()`

返回原始通达信逐笔成交字段，无标准字段映射（内部使用）。

---

# 参数映射

| 参数 | 标准值 | Mootdx 值 | 说明 |
|------|--------|-----------|------|
| `adjust` | `qfq` | `"qfq"` | 前复权 |
| `adjust` | `hfq` | `"hfq"` | 后复权 |
| `adjust` | `none` | `None` | 不复权（传 None） |
| `freq` | `5min` | `0` | 通达信频率代码：5分钟 |
| `freq` | `1min` | `8` | 通达信频率代码：1分钟 |
| `freq` | `15min` | `1` | 15分钟 |
| `freq` | `30min` | `2` | 30分钟 |
| `freq` | `60min` | `3` | 60分钟 |
| `freq` | `daily` | `9` | 日线（通过 `frequency=9` 调用） |
