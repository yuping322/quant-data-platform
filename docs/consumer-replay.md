# 财报、回购与换手率的离线回放

运行 [四个合成用例](../tests/test_consumer_replay.py) 即可核对 FC、SAA 和 MRE 共用的数据语义。用例在 pytest 临时目录构造快照，模拟供应商响应，经过实际写入路径和 `open_client` 读回。无需凭据，不读取本机行情。每次运行都重新生成快照 ID，在同一次运行内固定 ID 对照。

```bash
python -m pytest -q tests/test_consumer_replay.py
```

| 核对对象 | 样本与预期 |
|---|---|
| 财报更正 | A 的五季累计净利润为 10、30、60、100、50。更正的 `ann_date` 为 2025-05-01，`f_ann_date` 为 2025-05-02。用新快照回看 5 月 1 日仍为 10，5 月 3 日首季变为 12。旧快照读回不变。按披露时间查全部版本，行数由 10 变为 11 |
| 财报范围与冲突 | A 的母公司报表 99 由 `report_type` 单独标识。B 缺第三季，同一披露日的两笔更正 13 和 14 没有明确修订标记，均留待复核。首季保留 11，缺季仍缺 |
| 回购冲突 | `symbol / announce_date / repurchase_amount` 三列中，A 在 2025-01-02 同批出现金额 10 和 20。两行均排除，B 当天的 30 入库一次。重复导入新增 0 行 |
| 回购空窗 | 在只有日历的快照查回购返回 `MISSING`。加入 1 月 2 日仅含 A 的日分区后，按 `Filter("symbol", "eq", "B")` 查询该日为 `EMPTY`，日历核实分区存在。次日缺分区为 `PARTIAL`。FullA 的 `all` 分区查空时覆盖仍为 `unverified` |
| 换手率 | 同一份 `daily_basic.turnover_rate` 的 0.5、5、空值经 FullA 读回为 0.5、5、空值，经通用 Tushare 读回为 0.005、0.05、空值。两路均未用 `turnover_rate_f` 替代 |

## 使用边界

- [Tushare](../src/qdata/providers/tushare.py) 的 `financial_income` 以 `end_date` 为报告期，`f_ann_date` 优先、`ann_date` 备用，`n_income` 对应 `net_profit`。原生三项 `operating_revenue_yoy`、`net_profit_yoy`、`net_profit_cut` 在该适配器中没有直接填充。不能把 `fina_indicator` 的同比值当扣非金额。日粒度披露无法证明开盘前已知，也不证明当时已抓取。
- [东方财富](../src/qdata/providers/eastmoney.py) 映射 `DEDUCT_PARENT_NETPROFIT` 到 `net_profit_cut`，缺 `NOTICE_DATE` 时使用推定日，一次抓取同一业务键只保留最新披露。[新浪](../src/qdata/providers/sina.py) 使用推定日。这两种情况下，仅凭输出记录无法还原全部历史披露时间与修订。
- [回购写入](../scripts/fulla_coverage.py) 按股票和公告日判断已存在的记录。后来同键不同值不能追加，同日同额两项计划也无法区分。日历只能证明日分区存在，无法证明供应商收全公告。判定无事件还需来源覆盖、冲突与公告身份的证据。
- [FullA](../scripts/fulla_sessions.py) 与通用入口的 `stock_valuation.turnover_ratio` 单位不同。合并为小数时，只有确认来自该 FullA 转换的记录才除以 100。通用 Tushare 已转换。存量分区须另核来源与单位，不能按数值范围猜测。
