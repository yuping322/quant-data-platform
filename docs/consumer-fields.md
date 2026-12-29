# 从数据源到下游的六个字段

这些改动适用于采用本版代码的新采集和本地回放。已有分片、线上例行版本和下游依赖锁均保持原样。核对历史覆盖时，请固定快照，按分区检查字段和非空值。

| QData 字段 | 原始字段及处理 | 下游注意事项 |
|---|---|---|
| `money_flow.net_mf_volume_shares` | 通用 Tushare 和 FullA 日线均将 [moneyflow](https://tushare.pro/document/2?doc_id=170) 的 `net_mf_vol` 乘 100，保留净流出负号 | SAA 直接用股数。已有 `net_inflow` 是元，对应 SAA 的 `net_mf_amount_cny`。北交所缺报时保留空值，不能从分档买卖量推算 |
| `shareholder.pub_date` | [stk_holdernumber](https://tushare.pro/document/2?doc_id=166) 的 `ann_date` | FC 股东户数可按披露日读取。`report_date` 仍为统计截止日 |
| `top_shareholders.pub_date` | [top10_holders](https://tushare.pro/document/2?doc_id=61) 的 `ann_date` | 前十大股东明细。FC 的 `top10_holders` 聚合指标仍需下游适配 |
| `top10_float_shareholders.pub_date` | [top10_floatholders](https://tushare.pro/document/2?doc_id=62) 的 `ann_date` | 前十大流通股东明细，与前十大股东分表 |
| `analyst_forecast.forecast_year` | [东方财富采集逻辑](../scripts/fulla_events.py) 已保存的当年 EPS 预测目标财年，现可通过列投影读取 | `report_date` 为采集日。缺少研报发布时刻、历史版本和下一财年预测 |
| `etf_list.delist_date` | 场内 [fund_basic](https://tushare.pro/document/2?doc_id=19) 的 `delist_date` | 只取退市日，不以到期日代替。缺项不能证明仍在上市。ETF bundle 的独立目录需要单独核实 |

## 股东披露的时间边界

三张股东表在原业务键后追加 `pub_date` 作为存储键。排行榜按股票、报告期、公告日分组。不同公告日的更正分别保存。同日同键冲突沿用 FullA 的隔离规则，不能还原同一日内的先后版本。单项排名有记录也不能证明当期十名齐全。

FullA 隔离缺日期、日期无效或公告早于统计截止日的新记录。同一批中的有效记录仍可追加，报告用 `held_disclosure_dates` 分开记录日期缺失和提前披露的数量，状态为 `conflict`。整批无有效日期时失败。旧记录缺公告日时不能抵消新采集的有日期版本。时点查询应显式传 `knowledge_time`。新旧混合时未知披露日或公告早于统计截止日的行都被排除，若所读分区全部缺该列且有数据，客户端抛出 `InvalidQueryError`。不带时点的读取允许检查原始历史。日粒度公告不能证明开盘前可用。

## 离线验证

```bash
python -m pytest -q tests/test_consumer_fields.py tests/test_fulla_events.py
```

测试在临时目录为同一报告期构造旧分片和两次披露，验证重复采集、公告前后可见性及旧快照行为。同时从缺净量的旧模板生成新分片，验证正负号、缺失值、单位和公开客户端读回。
