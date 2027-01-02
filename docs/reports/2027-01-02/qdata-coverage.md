# 全库数据覆盖与项目复核

[核验记录](https://github.com/yuping322/quant-data-platform/actions/runs/53179916139) 核验快照 `snap_20270102045845_6647150454`。行情截止 2026-12-31。

快照文件 SHA-256 为 `d857c99fcd0bc6374d7ae3ee99d91c7ae4c4df43d88aea7c346c6f336942355a`。

115 张表共 113,283,026 行。例行回执记录了 cached 2、checked 16、conflict 14、not_due 1、ok 81、unverified 1。历史补数可能沿用上次例行状态。各表行数包含不同投影。请勿相加推算独立事件数。

## 消费项目

14 个项目中有 8 个需要复核必需表。表内检查与其他需求分列。空白项以横线表示。未触发复核不保证下游策略可用。

| 项目 | 历史要求 | 必需表需复核 | 可选表需复核 | 其他需求或限制 |
|---|---|---|---|---|
| qsearch | 监控从 2020 年起 / 指数池另需调入前一期成分 | adj_factor | chip_distribution、concept_member、daily_basic、fina_indicator、financial_income、goodwill、money_flow、stk_limit_price、stock_info、stock_suspend、stock_valuation | — |
| factor-compute | 按因子预热 / 财报与股东再前取 5 年 / 分析师 2 年 | adj_factor | analyst_forecast、bond_yield、chip_distribution、concept_member、dragon_tiger_detail、equity_pledge、fina_indicator、financial_balance、financial_cashflow、financial_income、gold_price、goodwill、money_flow、news_sentiment_daily、north_holdings、repurchase、restricted_release、shareholder、shareholder_changes、stk_limit_price、stock_valuation、top10_float_shareholders、top_shareholders | 回购计划和公告身份、预告更正和撤回状态、分析师真实发布版本与双财年、股东、跨境资金和指数等字段适配、境内一年期国债、期货结算价与转债条款、解禁公告时间、外部 ESG 与文本模型输入 |
| short-alpha-admission | 组合从 2021 年起 / 刷新日历前看 21 天 / 逐策略取相应扩展 | daily_basic、money_flow、stk_limit_price | dragon_tiger_detail、equity_pledge、fina_indicator、financial_income、repurchase、shareholder、shareholder_changes、stock_info、stock_suspend、stock_valuation、top10_float_shareholders、top_shareholders | 指数调整公告及可见时间、美股 SPY 与 CBOE VIX 的开盘前可见版本、龙虎榜事件身份、流通市值与机构标志、SAA 端换手率单位、净额字段和股票池适配 |
| market-risk-engine | 双池默认 509 个原始交易日 / 至少 433 个 / 财报、行业与权重另取 550 天 | fina_indicator、stock_valuation | money_flow、stk_limit_price | 需核实独立历史修订及换手单位 |
| strategy-builder | 默认预热 45 个自然日 / 按资产选择日线 | — | adj_factor | — |
| etf-strategy-admission | 按独立 ETF bundle 的目录与 known_at 验收 | — | etf_nav_premium、etf_share_flow、fund_nav | 独立 instrument_master 与 bundle 清单、境内国债曲线、跨境日历和公司行为 |
| etf-bundle-research | 按 ETF bundle 指定标的和历史范围 | — | — | 独立 bundle 的 known_at、标的目录与摘要 |
| investment-platform | 研究后端按任务取数 | — | etf_nav_premium、etf_share_flow、fina_indicator、financial_income、fund_nav | 股指期货合约与结算、历史期权买卖报价、港股公司行为与两市日历 |
| legacy-forecast | 2016 起的旧 DuckDB 迁移需求 | daily_basic、stk_limit_price、stock_info、stock_suspend | adj_factor | — |
| legacy-factors | 2016 起的旧 DuckDB 迁移需求 | daily_basic、stk_limit_price、stock_info、stock_suspend | adj_factor | — |
| legacy-ensemble | 中证 500 历史成分面板 | adj_factor、fina_indicator | — | — |
| backtest | 按回测资产与频率取数 | stock_info | money_flow | ETF 与 LOF 分钟行情、LOF 日线 |
| market-diagnostics | 市场诊断日行情与快照 | — | — | 供应商行业资金流排行 |
| etf-pool | ETF 上下市及每日成交额 | — | — | — |

## 逐表复核原因

字段后的数字为发生异常的分区名。缺列、全空和缺少部分日期分别记录。证券日差异按全表统计。实际使用前还需按项目时间范围、交易所和标的筛选。

| 项目 | 用途 | 表 | 原因与分区 |
|---|---|---|---|
| qsearch | 必需 | adj_factor | 证券日差异 |
| qsearch | 可选 | chip_distribution | 既有键冲突 |
| qsearch | 可选 | concept_member | include_date 缺列 all |
| qsearch | 可选 | daily_basic | 证券日差异 |
| qsearch | 可选 | fina_indicator | 既有键冲突 |
| qsearch | 可选 | financial_income | 既有键冲突 |
| qsearch | 可选 | goodwill | 披露日期异常、pub_date 部分缺日期 2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026 |
| qsearch | 可选 | money_flow | 证券日差异 |
| qsearch | 可选 | stk_limit_price | 证券日差异 |
| qsearch | 可选 | stock_info | 未核实 |
| qsearch | 可选 | stock_suspend | 字段证据不足 |
| qsearch | 可选 | stock_valuation | 证券日差异 |
| factor-compute | 必需 | adj_factor | 证券日差异 |
| factor-compute | 可选 | analyst_forecast | num_analysts 缺列 2026/2027 |
| factor-compute | 可选 | bond_yield | cn_gdp_yoy 缺列 2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026 |
| factor-compute | 可选 | chip_distribution | 既有键冲突 |
| factor-compute | 可选 | concept_member | include_date 缺列 all |
| factor-compute | 可选 | dragon_tiger_detail | 既有键冲突 |
| factor-compute | 可选 | equity_pledge | total_pledge_ratio 整列为空 all |
| factor-compute | 可选 | fina_indicator | 既有键冲突 |
| factor-compute | 可选 | financial_balance | contract_liabilities 整列为空 2015/2016/2017 |
| factor-compute | 可选 | financial_cashflow | depreciation_amortization 整列为空 2012/2013/2014 |
| factor-compute | 可选 | financial_income | 既有键冲突、adjusted_net_profit 整列为空 2012/2013/2014、credit_impairment_loss 整列为空 2012/2013/2014/2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026、net_profit_cut 整列为空 2012/2013/2014/2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026、net_profit_yoy 整列为空 2012/2013/2014/2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026、operate_net_income 整列为空 2012/2013/2014、operating_revenue_yoy 整列为空 2012/2013/2014/2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026 |
| factor-compute | 可选 | gold_price | gold_price_usd 缺列 2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026 |
| factor-compute | 可选 | goodwill | 披露日期异常、goodwill_impairment 缺列 2012/2013/2014/2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026、pub_date 部分缺日期 2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025/2026 |
| factor-compute | 可选 | money_flow | 证券日差异 |
| factor-compute | 可选 | news_sentiment_daily | sentiment_zscore 整列为空 2026 |
| factor-compute | 可选 | north_holdings | hold_amount 缺列 2026 |
| factor-compute | 可选 | repurchase | 既有键冲突 |
| factor-compute | 可选 | restricted_release | 既有键冲突 |
| factor-compute | 可选 | shareholder | 既有键冲突、披露日期异常、num_shareholders_change 整列为空 1900/1999/2004/2010、num_shareholders_change_pct 整列为空 1900/1999/2004/2010、pub_date 部分缺日期 2026 |
| factor-compute | 可选 | shareholder_changes | 既有键冲突 |
| factor-compute | 可选 | stk_limit_price | 证券日差异 |
| factor-compute | 可选 | stock_valuation | 证券日差异 |
| factor-compute | 可选 | top10_float_shareholders | 既有键冲突、披露日期异常、pub_date 部分缺日期 2026 |
| factor-compute | 可选 | top_shareholders | 既有键冲突、披露日期异常、pub_date 部分缺日期 2026 |
| short-alpha-admission | 必需 | daily_basic | 证券日差异 |
| short-alpha-admission | 必需 | money_flow | 证券日差异 |
| short-alpha-admission | 必需 | stk_limit_price | 证券日差异 |
| short-alpha-admission | 可选 | dragon_tiger_detail | 既有键冲突 |
| short-alpha-admission | 可选 | equity_pledge | total_pledge_ratio 整列为空 all |
| short-alpha-admission | 可选 | fina_indicator | 既有键冲突 |
| short-alpha-admission | 可选 | financial_income | 既有键冲突 |
| short-alpha-admission | 可选 | repurchase | 既有键冲突 |
| short-alpha-admission | 可选 | shareholder | 既有键冲突、披露日期异常、pub_date 部分缺日期 2026 |
| short-alpha-admission | 可选 | shareholder_changes | 既有键冲突 |
| short-alpha-admission | 可选 | stock_info | 未核实 |
| short-alpha-admission | 可选 | stock_suspend | 字段证据不足 |
| short-alpha-admission | 可选 | stock_valuation | 证券日差异 |
| short-alpha-admission | 可选 | top10_float_shareholders | 既有键冲突、披露日期异常、pub_date 部分缺日期 2026 |
| short-alpha-admission | 可选 | top_shareholders | 既有键冲突、披露日期异常、pub_date 部分缺日期 2026 |
| market-risk-engine | 必需 | fina_indicator | 既有键冲突 |
| market-risk-engine | 必需 | stock_valuation | 证券日差异 |
| market-risk-engine | 可选 | money_flow | 证券日差异 |
| market-risk-engine | 可选 | stk_limit_price | 证券日差异 |
| strategy-builder | 可选 | adj_factor | 证券日差异 |
| etf-strategy-admission | 可选 | etf_nav_premium | 既有键冲突 |
| etf-strategy-admission | 可选 | etf_share_flow | ann_date 整列为空 2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025、ann_date 部分缺日期 2026 |
| etf-strategy-admission | 可选 | fund_nav | 既有键冲突 |
| investment-platform | 可选 | etf_nav_premium | 既有键冲突 |
| investment-platform | 可选 | etf_share_flow | ann_date 整列为空 2015/2016/2017/2018/2019/2020/2021/2022/2023/2024/2025、ann_date 部分缺日期 2026 |
| investment-platform | 可选 | fina_indicator | 既有键冲突 |
| investment-platform | 可选 | financial_income | 既有键冲突 |
| investment-platform | 可选 | fund_nav | 既有键冲突 |
| legacy-forecast | 必需 | daily_basic | 证券日差异 |
| legacy-forecast | 必需 | stk_limit_price | 证券日差异 |
| legacy-forecast | 必需 | stock_info | 未核实 |
| legacy-forecast | 必需 | stock_suspend | 字段证据不足 |
| legacy-forecast | 可选 | adj_factor | 证券日差异 |
| legacy-factors | 必需 | daily_basic | 证券日差异 |
| legacy-factors | 必需 | stk_limit_price | 证券日差异 |
| legacy-factors | 必需 | stock_info | 未核实 |
| legacy-factors | 必需 | stock_suspend | 字段证据不足 |
| legacy-factors | 可选 | adj_factor | 证券日差异 |
| legacy-ensemble | 必需 | adj_factor | 证券日差异 |
| legacy-ensemble | 必需 | fina_indicator | 既有键冲突 |
| backtest | 必需 | stock_info | 未核实 |
| backtest | 可选 | money_flow | 证券日差异 |

## 证券日对账

以 stock_daily 为基准。多出记录可能来自停牌。重复可能来自修订。差异数不代表应直接补写的数量。

| 表 | 缺少 | 多出 | 重复 | 有差异的日期数 |
|---|---:|---:|---:|---:|
| adj_factor | 80,174 | 272,870 | 0 | 2916 |
| daily_basic | 90,435 | 0 | 0 | 1947 |
| money_flow | 342,008 | 569 | 0 | 2878 |
| stk_limit_price | 92,144 | 379,428 | 0 | 2916 |
| stock_daily | 0 | 0 | 0 | 0 |
| stock_valuation | 90,362 | 0 | 0 | 1945 |

## 披露日期与字段证据

仅列出发现问题的检查。报告日期或披露日期缺失和无法解析均计无效。

| 表 | 无效报告日 | 无效披露日 | 披露早于报告日 | 其他异常 |
|---|---:|---:|---:|---|
| goodwill | 0 | 108934 | 0 | — |
| shareholder | 0 | 203 | 2923 | — |
| stock_suspend | — | — | — | 停牌原因缺失、复牌日期缺失 |
| top10_float_shareholders | 0 | 2112 | 0 | — |
| top_shareholders | 0 | 2458 | 0 | — |

## 全部登记表

实读区间只列核验过的日期。未做日期扫描的表显示横线。目标频率来自维护计划。例行回执状态不能证明所有字段、上市区间和历史版本均已核实。

| 表 | 优先级 / 批次 | 目标频率 | 行数 | 实读区间 | 回执 | 必需项目 | 可选项目 |
|---|---|---|---:|---|---|---|---|
| `adj_factor` | P0 / H0 | 保留日更 | 12,325,154 | 2015-01-05 至 2026-12-31 | checked | qsearch、factor-compute、legacy-ensemble | strategy-builder、legacy-forecast、legacy-factors |
| `index_components` | P1 / H0 | 日查变更，月核调样 | 660,697 | — | ok | — | qsearch |
| `index_daily` | P0 / H0 | 保留日更 | 92,094 | 2015-01-05 至 2026-12-31 | checked | short-alpha-admission、market-risk-engine、legacy-forecast、legacy-factors、backtest、market-diagnostics | qsearch、factor-compute、strategy-builder、etf-strategy-admission、investment-platform |
| `index_spot` | P2 / H0 | 保留日更 | 800 | — | ok | — | — |
| `index_weight` | P0 / H0 | 日查变更，月核调样 | 660,697 | — | ok | short-alpha-admission、market-risk-engine、legacy-ensemble、backtest | qsearch、factor-compute |
| `industry_daily` | P0 / H0 | 保留日更 | 1,531,216 | — | checked | market-diagnostics | — |
| `limit_data` | P0 / H0 | 保留日更 | 351,639 | — | checked | — | — |
| `limit_down_pool` | P2 / H0 | 保留日更 | 490 | — | ok | — | — |
| `limit_stats` | P2 / H0 | 保留日更 | 25 | — | ok | — | — |
| `limit_up_pool` | P2 / H0 | 保留日更 | 1,924 | — | ok | — | — |
| `market_spot` | P0 / H0 | 保留日更 | 139,422 | — | ok | market-diagnostics | — |
| `name_history` | P0 / H0 | 日查变更，周核全量 | 14,306 | — | ok | legacy-forecast、legacy-factors | short-alpha-admission |
| `st_history` | P0 / H0 | 保留日更 | 4,887 | — | ok | legacy-forecast、legacy-factors | qsearch、short-alpha-admission |
| `stk_limit_price` | P0 / H0 | 保留日更 | 12,419,742 | 2015-01-05 至 2026-12-31 | checked | short-alpha-admission、legacy-forecast、legacy-factors | qsearch、factor-compute、market-risk-engine |
| `stock_daily` | P0 / H0 | 保留日更 | 12,132,458 | 2015-01-05 至 2026-12-31 | checked | qsearch、factor-compute、short-alpha-admission、market-risk-engine、strategy-builder、legacy-forecast、legacy-factors、legacy-ensemble、backtest | investment-platform |
| `stock_info` | P0 / H0 | 日查变更，周核全量 | 41,525 | — | unverified | legacy-forecast、legacy-factors、backtest | qsearch、short-alpha-admission |
| `stock_suspend` | P0 / H0 | 保留日更 | 337,477 | — | ok | legacy-forecast、legacy-factors | qsearch、short-alpha-admission |
| `trading_calendar` | P0 / H0 | 每日查范围，临近到期续期 | 6,574 | 2010-01-04 至 2027-12-31 | not_due | qsearch、factor-compute、short-alpha-admission、market-risk-engine、legacy-forecast、legacy-factors、legacy-ensemble、backtest | investment-platform |
| `daily_basic` | P0 / H1 | 保留日更 | 12,042,023 | 2015-01-05 至 2026-12-31 | ok | short-alpha-admission、legacy-forecast、legacy-factors | qsearch |
| `money_flow` | P0 / H1 | 保留日更 | 11,791,019 | 2015-01-05 至 2026-12-31 | checked | short-alpha-admission | qsearch、factor-compute、market-risk-engine、backtest |
| `share_structure` | P2 / H1 | 父表变更后按受影响区间重算 | 278,844 | — | ok | — | — |
| `stock_valuation` | P0 / H1 | 保留日更 | 12,042,096 | 2015-01-05 至 2026-12-31 | checked | market-risk-engine | qsearch、factor-compute、short-alpha-admission |
| `etf_option_iv_surface` | P1 / H2 | 父表变更后按受影响区间重算 | 10,201 | — | cached | — | etf-strategy-admission、investment-platform |
| `option_daily` | P0 / H2 | 逐交易日，周补漏 | 1,263,104 | — | ok | — | short-alpha-admission、backtest |
| `option_list` | P0 / H2 | 日查变更，周核全量 | 132,284 | — | ok | — | short-alpha-admission |
| `option_stats` | P0 / H2 | 逐交易日，周补漏 | 10,201 | 2021-01-04 至 2026-12-31 | cached | short-alpha-admission | — |
| `industry` | P0 / H3 | 日查变更，周核全量 | 35,373 | — | ok | market-risk-engine、legacy-forecast、legacy-factors、legacy-ensemble | qsearch、factor-compute、short-alpha-admission、strategy-builder、investment-platform、backtest |
| `industry_news_sentiment` | P2 / H3 | 父表变更后按受影响区间重算 | 149 | — | ok | — | — |
| `audit_opinion` | P1 / H4 | 日扫事件，周查更正 | 56,254 | — | ok | — | factor-compute、short-alpha-admission |
| `balance_detailed` | P2 / H4 | 父表变更后按受影响区间重算 | 269,228 | — | ok | — | — |
| `cashflow_detailed` | P2 / H4 | 父表变更后按受影响区间重算 | 274,554 | — | ok | — | — |
| `disclosure_date` | P2 / H4 | 保留周更及月度回查 | 5,587 | — | ok | — | — |
| `fina_indicator` | P0 / H4 | 日扫公告，周月回查 | 293,808 | — | conflict | market-risk-engine、legacy-ensemble | qsearch、factor-compute、short-alpha-admission、investment-platform |
| `finance_indicators` | P1 / H4 | 父表变更后按受影响区间重算 | 293,808 | — | ok | — | qsearch、short-alpha-admission、backtest |
| `financial_balance` | P0 / H4 | 日扫公告，周月回查 | 269,228 | — | ok | — | qsearch、factor-compute、short-alpha-admission、investment-platform |
| `financial_cashflow` | P0 / H4 | 日扫公告，周月回查 | 274,554 | — | ok | — | qsearch、factor-compute、short-alpha-admission、investment-platform |
| `financial_income` | P0 / H4 | 日扫公告，周月回查 | 280,726 | — | conflict | — | qsearch、factor-compute、short-alpha-admission、investment-platform |
| `goodwill` | P1 / H4 | 父表变更后按受影响区间重算 | 233,025 | — | ok | — | qsearch、factor-compute |
| `income_detailed` | P2 / H4 | 父表变更后按受影响区间重算 | 280,726 | — | ok | — | — |
| `revenue_composition` | P2 / H4 | 保留周更及月度回查 | 112,968 | — | ok | — | — |
| `analyst_forecast` | P1 / H5 | 保留周更及月度回查 | 8,165 | — | ok | — | factor-compute、market-risk-engine |
| `analyst_report` | P1 / H5 | 保留周更及月度回查 | 2,105 | — | ok | — | — |
| `dividend` | P2 / H5 | 保留周更及月度回查 | 217,608 | — | ok | — | — |
| `dividend_detail` | P2 / H5 | 保留周更及月度回查 | 194 | — | ok | — | — |
| `dragon_tiger` | P0 / H5 | 保留日更 | 205,276 | — | checked | — | qsearch、factor-compute、short-alpha-admission |
| `dragon_tiger_detail` | P1 / H5 | 日扫事件，周查更正 | 48,073 | — | conflict | — | factor-compute、short-alpha-admission |
| `eco_calendar` | P1 / H5 | 按发布期，周查修订 | 1,480 | — | conflict | — | — |
| `equity_pledge` | P1 / H5 | 日扫事件，周查更正 | 167,071 | — | ok | — | factor-compute、short-alpha-admission |
| `fund_portfolio` | P1 / H5 | 按披露，周轮转核对 | 4,894 | — | ok | — | short-alpha-admission |
| `insider_trade` | P1 / H5 | 保留周更及月度回查 | 735 | — | conflict | — | — |
| `institution_holdings` | P2 / H5 | 按披露，周轮转核对 | 4,894 | — | ok | — | — |
| `institutional_research` | P1 / H5 | 保留周更及月度回查 | 339,917 | — | ok | — | factor-compute |
| `major_contract` | P1 / H5 | 保留周更及月度回查 | 103 | — | ok | — | — |
| `performance_express` | P1 / H5 | 日扫事件，周查更正 | 20,207 | — | checked | — | — |
| `performance_forecast` | P1 / H5 | 日扫事件，周查更正 | 83,439 | — | ok | — | factor-compute、short-alpha-admission |
| `repurchase` | P1 / H5 | 日扫事件，周查更正 | 63,168 | — | conflict | — | factor-compute、short-alpha-admission |
| `restricted_release` | P1 / H5 | 保留周更及月度回查 | 26,464 | — | conflict | — | factor-compute |
| `shareholder` | P0 / H5 | 日扫事件，周查更正 | 483,327 | — | conflict | — | factor-compute、short-alpha-admission |
| `shareholder_changes` | P1 / H5 | 日扫事件，周查更正 | 452,477 | — | conflict | — | factor-compute、short-alpha-admission |
| `stock_announcement` | P1 / H5 | 日扫事件，周查更正 | 10,648 | — | ok | — | investment-platform |
| `stock_pledge_detail` | P1 / H5 | 日扫事件，周查更正 | 167,071 | — | ok | — | factor-compute |
| `top10_float_shareholders` | P1 / H5 | 日扫事件，周查更正 | 1,740,695 | — | conflict | — | factor-compute、short-alpha-admission |
| `top_shareholders` | P1 / H5 | 日扫事件，周查更正 | 1,976,200 | — | conflict | — | factor-compute、short-alpha-admission |
| `etf_hist` | P0 / H6 | 保留日更 | 2,914,708 | 2015-01-05 至 2026-12-31 | checked | etf-strategy-admission、etf-bundle-research、etf-pool | short-alpha-admission、strategy-builder、investment-platform、backtest |
| `etf_list` | P0 / H6 | 日查变更，周核全量 | 21,563 | — | ok | etf-pool | — |
| `etf_nav_premium` | P1 / H6 | 保留日更 | 855,586 | — | conflict | — | etf-strategy-admission、investment-platform |
| `etf_share_flow` | P1 / H6 | 保留日更 | 2,166,859 | — | ok | — | etf-strategy-admission、investment-platform |
| `fund_list` | P2 / H6 | 保留周更及月度回查 | 188,533 | — | ok | — | — |
| `fund_nav` | P1 / H6 | 保留日更 | 11,322,560 | — | conflict | — | etf-strategy-admission、investment-platform |
| `index_daily_basic` | P0 / H6 | 保留日更 | 104,459 | — | checked | — | factor-compute |
| `index_valuation` | P1 / H6 | 保留日更 | 950 | — | ok | — | etf-strategy-admission、investment-platform |
| `lof_list` | P2 / H6 | 保留周更及月度回查 | 2,465 | — | ok | — | — |
| `bond_yield` | P1 / H7 | 按来源交易日和可见时间 | 3,196 | — | ok | — | factor-compute、etf-strategy-admission、investment-platform |
| `commodity_futures_daily` | P1 / H7 | 保留周更及月度回查 | 27,329 | — | ok | — | factor-compute |
| `cpi_data` | P2 / H7 | 按发布期，周查修订 | 143 | — | ok | — | — |
| `crude_oil` | P2 / H7 | 按来源交易日和可见时间 | 22 | — | ok | — | — |
| `currency_exchange_rate` | P1 / H7 | 按来源交易日和可见时间 | 3,072 | — | ok | — | factor-compute、etf-strategy-admission、investment-platform |
| `foreign_trade` | P1 / H7 | 按发布期，周查修订 | 16 | — | ok | — | factor-compute |
| `gdp_data` | P2 / H7 | 按发布期，周查修订 | 47 | — | ok | — | — |
| `gold_price` | P1 / H7 | 按来源交易日和可见时间 | 2,916 | — | ok | — | factor-compute |
| `m2_supply` | P2 / H7 | 按发布期，周查修订 | 143 | — | ok | — | — |
| `macro_indicator` | P2 / H7 | 按发布期，周查修订 | 64,135 | — | ok | — | — |
| `macro_series` | P1 / H7 | 按发布期，周查修订 | 64,135 | — | ok | — | factor-compute |
| `pmi_index` | P2 / H7 | 按发布期，周查修订 | 144 | — | ok | — | — |
| `ppi_data` | P2 / H7 | 按发布期，周查修订 | 143 | — | ok | — | — |
| `shibor_rate` | P2 / H7 | 保留日更 | 2,971 | — | ok | — | — |
| `social_financing` | P2 / H7 | 按发布期，周查修订 | 143 | — | ok | — | — |
| `ah_premium` | P1 / H8 | 保留周更及月度回查 | 5,275 | — | ok | — | factor-compute、short-alpha-admission |
| `block_deal_summary` | P2 / H8 | 父表变更后按受影响区间重算 | 25 | — | ok | — | — |
| `block_trade` | P0 / H8 | 保留日更 | 579,728 | — | checked | — | factor-compute |
| `broker_recommend` | P1 / H8 | 保留周更及月度回查 | 86 | — | ok | — | factor-compute |
| `call_auction` | P1 / H8 | 每日，标明样本与时段 | 370 | — | ok | — | backtest |
| `chip_distribution` | P1 / H8 | 保留周更及月度回查 | 139,422 | — | conflict | — | qsearch、factor-compute |
| `concept_list` | P2 / H8 | 保留周更及月度回查 | 15,102 | — | ok | — | — |
| `concept_member` | P1 / H8 | 保留周更及月度回查 | 4,981 | — | ok | — | qsearch、factor-compute |
| `concept_sentiment` | P2 / H8 | 父表变更后按受影响区间重算 | 1,459 | — | ok | — | — |
| `convert_bond_hist` | P0 / H8 | 保留日更 | 791,342 | — | checked | — | factor-compute、investment-platform、backtest |
| `convert_bond_list` | P2 / H8 | 保留周更及月度回查 | 7,120 | — | ok | — | — |
| `index_minute` | P1 / H8 | 每日，标明样本与时段 | 13,384 | — | ok | — | — |
| `index_monthly` | P2 / H8 | 完整周期结束后重算 | 96 | — | ok | — | — |
| `index_weekly` | P2 / H8 | 完整周期结束后重算 | 480 | — | ok | — | — |
| `margin_trading` | P0 / H8 | 每日，允许晚一个交易日 | 6,728,293 | — | checked | — | qsearch、factor-compute |
| `news_flash` | P2 / H8 | 保留日更 | 7,944 | — | ok | — | — |
| `news_raw` | P2 / H8 | 保留日更 | 7,923 | — | ok | — | — |
| `news_sentiment_daily` | P1 / H8 | 父表变更后按受影响区间重算 | 2,832 | — | ok | — | qsearch、factor-compute |
| `news_sources` | P2 / H8 | 保留日更 | 4 | — | ok | — | — |
| `north_holdings` | P1 / H8 | 保留周更及月度回查 | 24,677 | — | ok | — | qsearch、factor-compute |
| `north_money` | P0 / H8 | 每日，保留实际观测日 | 2,826 | — | checked | — | factor-compute、backtest、market-diagnostics |
| `stock_hot_rank` | P1 / H8 | 保留日更 | 500 | — | ok | — | qsearch |
| `stock_minute` | P1 / H8 | 每日，标明样本与时段 | 99,960 | — | ok | — | investment-platform、backtest |
| `stock_monthly` | P2 / H8 | 完整周期结束后重算 | 16,743 | — | ok | — | — |
| `stock_news` | P1 / H8 | 保留日更 | 4,315 | — | ok | — | factor-compute |
| `stock_weekly` | P2 / H8 | 完整周期结束后重算 | 83,602 | — | ok | — | — |
| `theme_meta` | P2 / H8 | 保留周更及月度回查 | 2,187 | — | ok | — | — |
| `theme_stock` | P2 / H8 | 保留周更及月度回查 | 1,014 | — | ok | — | — |
