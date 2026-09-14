# THSQuant (同花顺) 数据源字段映射大全

> **定位**：THSQuant 适配器不实现任何 `AbstractDataSource` 标准数据接口。
> 本适配器仅用于同花顺量化的**回测管理**（创建/运行/查询回测），
> 不提供行情、财务、估值等数据查询功能。

---

# 实现的方法

均为回测管理专用方法（非标准 `get_*` 数据接口）：

| 方法 | 返回说明 |
|------|----------|
| `check_login()` | 登录状态检查 |
| `get_session_info()` | 当前会话信息 |
| `list_strategies()` | 策略列表 |
| `get_strategy_info(algo_id)` | 策略详情 |
| `create_strategy(name, code)` | 创建新策略 |
| `save_strategy(algo_id, name, code)` | 保存策略代码 |
| `delete_strategy(algo_id)` | 删除策略 |
| `run_backtest(algo_id, ...)` | 运行回测 |
| `poll_backtest_status(backtest_id)` | 轮询回测状态 |
| `wait_for_backtest(backtest_id)` | 等待回测完成 |
| `get_backtest_report(backtest_id)` | 回测报告 |
| `get_backtest_info(backtest_id)` | 回测基本信息 |
| `get_backtest_detail(backtest_id)` | 回测详情 |
| `get_backtest_performance(backtest_id)` | 绩效指标 |
| `get_trade_log(backtest_id)` | 交易记录 |
| `get_backtest_log(backtest_id)` | 回测日志 |
| `get_daily_position_gains(backtest_id)` | 每日持仓与收益 |

---

# 字段映射

回测 API 返回的 JSON 字段取决于同花顺量化平台，字段名由 THSQuant 定义，adapter 层直接透传。

# 参数映射

| 参数 | 标准值 | THSQuant 值 |
|------|--------|-------------|
| `adjust` | `qfq` | `"qfq"` |
| `adjust` | `hfq` | `"hfq"` |
| `adjust` | `none` | `""` |
| `freq` | `5min` | `"5"` |

> 注意：以上参数映射已声明但从未使用（所有标准数据方法均返回 `pd.DataFrame()`）。
