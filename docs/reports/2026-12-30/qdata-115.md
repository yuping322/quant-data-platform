# 全部 115 张表的覆盖情况

> 本页保留实施前的计划或盘点结果。发布后的数据和待复核项见[本轮验收报告](qdata-delivery.md)。

基于 snap_20261229031204_8e62f83c2f。本表核查清单中的行数、最近日期、样本范围和状态。缺少字段统计的旧快照仍需实读分区。项目名对应[盘点报告](qdata-audit.md)中的配置名。

“旧库”指 [analysis_v2 的表定义](https://github.com/yuping322/analysis_v2/tree/690bce0ce64364accee7c86e43a958e01a75d3fc/analysis_v2/schemas/contracts)。同名同类型不保证来源、单位、历史覆盖和可见时间相同。空集只指本轮查询结果。

| 表 | 例行状态 | 总行数 | 最近日期 | 已知范围 | 基础消费者 | 扩展消费者 | 旧库字段数 |
|---|---|---:|---|---|---|---|---:|
| `analyst_report` | 有冲突 | 1,834 | 2026-12-28 | — | — | — | 7 |
| `dragon_tiger_detail` | 有冲突 | 13,142 | 2026-12-28 | — | — | factor-compute、short-alpha-admission | 8 |
| `eco_calendar` | 有冲突 | 1,363 | 2026-12-28 | — | — | — | 7 |
| `equity_pledge` | 有冲突 | 393 | 2026-12-28 | — | — | factor-compute、short-alpha-admission | 8 |
| `fund_portfolio` | 有冲突 | 1,765 | 2026-09-30 | 每周轮换最多20只股票或混合基金 | — | short-alpha-admission | 7 |
| `insider_trade` | 有冲突 | 657 | 2026-12-28 | — | — | — | 9 |
| `major_contract` | 有冲突 | 84 | 2026-12-28 | — | — | — | 8 |
| `performance_express` | 本轮空集 | 20,207 | 2026-11-06 | — | — | — | 8 |
| `repurchase` | 有冲突 | 62,979 | 2026-12-28 | — | — | factor-compute、short-alpha-admission | 8 |
| `shareholder_changes` | 有冲突 | 1,095 | 2026-12-28 | — | — | factor-compute、short-alpha-admission | 8 |
| `stock_announcement` | 有冲突 | 2,329 | 2026-12-28 | — | — | investment-platform | 6 |
| `stock_pledge_detail` | 有冲突 | 393 | 2026-12-28 | — | — | factor-compute | 8 |
| `top10_float_shareholders` | 有冲突 | 2,112 | 2026-12-24 | — | — | factor-compute、short-alpha-admission | 7 |
| `top_shareholders` | 有冲突 | 2,458 | 2026-12-28 | — | — | factor-compute、short-alpha-admission | 9 |
| `adj_factor` | 已核验 | 12,308,397 | 2026-12-28 | — | qsearch、factor-compute、legacy-ensemble | strategy-builder、legacy-forecast、legacy-factors | 4 |
| `ah_premium` | 正常 | 4,642 | 2026-12-28 | — | — | factor-compute、short-alpha-admission | 7 |
| `analyst_forecast` | 正常 | 2,720 | 2026-12-29 | 采集日当年 EPS 预测 | — | factor-compute、market-risk-engine | 5 |
| `audit_opinion` | 正常 | 40 | 2025-12-31 | 每周轮换最多40只股票 | — | factor-compute、short-alpha-admission | 5 |
| `balance_detailed` | 正常 | 229,492 | 2026-12-23 | — | — | — | 35 |
| `block_deal_summary` | 正常 | 22 | 2026-12-28 | — | — | — | 9 |
| `block_trade` | 已核验 | 579,447 | 2026-12-28 | — | — | factor-compute | 15 |
| `bond_yield` | 正常 | 21 | 2026-12-28 | US Treasury | — | factor-compute、etf-strategy-admission、investment-platform | 14 |
| `broker_recommend` | 正常 | 86 | 2026-12-27 | — | — | factor-compute | — |
| `call_auction` | 正常 | 200 | 2026-12-28 | 上证50开盘撮合 逐笔09:25或分时09:30快照 | — | backtest | 8 |
| `cashflow_detailed` | 正常 | 234,196 | 2026-12-23 | — | — | — | 22 |
| `chip_distribution` | 正常 | 122,689 | 2026-12-28 | — | — | qsearch、factor-compute | — |
| `commodity_futures_daily` | 正常 | 24,045 | 2026-12-28 | — | — | factor-compute | 9 |
| `concept_list` | 正常 | 10,068 | 2026-12-29 | — | — | — | 6 |
| `concept_member` | 正常 | 3,036 | 2026-12-29 | rotating 40 boards | — | qsearch、factor-compute | 4 |
| `concept_sentiment` | 正常 | 611 | 2026-12-28 | 新浪快讯与已观测概念 | — | — | 8 |
| `convert_bond_hist` | 已核验 | 790,430 | 2026-12-28 | — | — | factor-compute、investment-platform、backtest | 11 |
| `convert_bond_list` | 正常 | 4,746 | 2026-12-29 | — | — | — | 7 |
| `cpi_data` | 正常 | 143 | 2026-11-30 | — | — | — | 5 |
| `crude_oil` | 正常 | 18 | 2026-12-22 | WTI Cushing USD/bbl | — | — | 4 |
| `currency_exchange_rate` | 正常 | 21 | 2026-12-28 | — | — | factor-compute、etf-strategy-admission、investment-platform | 7 |
| `daily_basic` | 正常 | 122,689 | 2026-12-28 | — | short-alpha-admission、legacy-forecast、legacy-factors | qsearch | 16 |
| `disclosure_date` | 正常 | 5,587 | 2026-09-30 | — | — | — | 5 |
| `dividend` | 正常 | 217,596 | 2026-12-29 | — | — | — | 6 |
| `dividend_detail` | 正常 | 181 | 2026-12-28 | — | — | — | 9 |
| `dragon_tiger` | 已核验 | 204,998 | 2026-12-28 | — | — | qsearch、factor-compute、short-alpha-admission | 8 |
| `etf_hist` | 已核验 | 2,908,074 | 2026-12-28 | — | etf-strategy-admission、etf-bundle-research、etf-pool | short-alpha-admission、strategy-builder、investment-platform、backtest | 9 |
| `etf_list` | 正常 | 12,311 | 2026-12-29 | — | etf-pool | — | 8 |
| `etf_nav_premium` | 正常 | 45,718 | 2026-12-28 | — | — | etf-strategy-admission、investment-platform | — |
| `etf_option_iv_surface` | 正常 | 176 | 2026-12-28 | — | — | etf-strategy-admission、investment-platform | — |
| `etf_share_flow` | 正常 | 38,401 | 2026-12-28 | — | — | etf-strategy-admission、investment-platform | — |
| `fina_indicator` | 正常 | 253,748 | 2026-12-28 | — | market-risk-engine、legacy-ensemble | qsearch、factor-compute、short-alpha-admission、investment-platform | 26 |
| `finance_indicators` | 正常 | 253,345 | 2026-12-28 | — | — | qsearch、short-alpha-admission、backtest | 33 |
| `financial_balance` | 正常 | 229,494 | 2026-12-23 | — | — | qsearch、factor-compute、short-alpha-admission、investment-platform | 51 |
| `financial_cashflow` | 正常 | 234,224 | 2026-12-23 | — | — | qsearch、factor-compute、short-alpha-admission、investment-platform | 24 |
| `financial_income` | 正常 | 236,417 | 2026-12-23 | — | — | qsearch、factor-compute、short-alpha-admission、investment-platform | 38 |
| `foreign_trade` | 正常 | 16 | 2026-11-30 | 中国月度商品进出口 / 千美元 | — | factor-compute | 7 |
| `fund_list` | 正常 | 125,608 | 2026-12-29 | — | — | — | 10 |
| `fund_nav` | 正常 | 47,645 | 2026-12-28 | — | — | etf-strategy-admission、investment-platform | 6 |
| `gdp_data` | 正常 | 47 | 2026-09-30 | — | — | — | 5 |
| `gold_price` | 正常 | 22 | 2026-12-28 | — | — | factor-compute | 5 |
| `goodwill` | 正常 | 108,934 | 2026-09-30 | — | — | qsearch、factor-compute | 6 |
| `income_detailed` | 正常 | 236,416 | 2026-12-23 | — | — | — | 29 |
| `index_components` | 正常 | 655,997 | 2026-11-30 | — | — | qsearch | 4 |
| `index_daily` | 已核验 | 91,998 | 2026-12-28 | — | short-alpha-admission、market-risk-engine、legacy-forecast、legacy-factors、backtest、market-diagnostics | qsearch、factor-compute、strategy-builder、etf-strategy-admission、investment-platform | 9 |
| `index_daily_basic` | 已核验 | 104,345 | 2026-12-28 | — | — | factor-compute | 8 |
| `index_minute` | 正常 | 8,365 | 2026-12-28 | tracked indices | — | — | 11 |
| `index_monthly` | 正常 | 64 | 2026-11-30 | — | — | — | 9 |
| `index_spot` | 正常 | 704 | 2026-12-28 | — | — | — | 13 |
| `index_valuation` | 正常 | 836 | 2026-12-28 | — | — | etf-strategy-admission、investment-platform | 6 |
| `index_weekly` | 正常 | 448 | 2026-12-25 | — | — | — | 9 |
| `index_weight` | 正常 | 655,997 | 2026-11-30 | — | short-alpha-admission、market-risk-engine、legacy-ensemble、backtest | qsearch、factor-compute | 5 |
| `industry` | 正常 | 17,688 | 2026-12-29 | — | market-risk-engine、legacy-forecast、legacy-factors、legacy-ensemble | qsearch、factor-compute、short-alpha-admission、strategy-builder、investment-platform、backtest | 7 |
| `industry_daily` | 已核验 | 1,529,899 | 2026-12-28 | — | market-diagnostics | — | 11 |
| `industry_news_sentiment` | 正常 | 58 | 2026-12-28 | 申万一级 / 按已报道股票等权 | — | — | 12 |
| `institution_holdings` | 正常 | 1,765 | 2026-09-30 | 仅已公告的基金持仓样本 | — | — | 8 |
| `institutional_research` | 正常 | 365 | 2026-12-28 | — | — | factor-compute | 6 |
| `limit_data` | 已核验 | 351,332 | 2026-12-28 | — | — | — | 10 |
| `limit_down_pool` | 正常 | 412 | 2026-12-28 | — | — | — | 7 |
| `limit_stats` | 正常 | 22 | 2026-12-28 | — | — | — | 6 |
| `limit_up_pool` | 正常 | 1,746 | 2026-12-28 | — | — | — | 12 |
| `lof_list` | 正常 | 1,479 | 2026-12-29 | — | — | — | 5 |
| `m2_supply` | 正常 | 143 | 2026-11-30 | — | — | — | 7 |
| `macro_indicator` | 正常 | 64,108 | 2026-12-28 | — | — | — | 4 |
| `macro_series` | 正常 | 64,108 | 2026-12-28 | — | — | factor-compute | 3 |
| `margin_trading` | 已核验 | 6,714,804 | 2026-12-25 | — | — | qsearch、factor-compute | 8 |
| `market_spot` | 正常 | 122,689 | 2026-12-28 | — | market-diagnostics | — | 12 |
| `money_flow` | 已核验 | 11,773,994 | 2026-12-28 | — | short-alpha-admission | qsearch、factor-compute、market-risk-engine、backtest | 13 |
| `name_history` | 正常 | 14,302 | 2026-12-28 | — | legacy-forecast、legacy-factors | short-alpha-admission | 6 |
| `news_flash` | 正常 | 2,704 | 2026-12-28 | — | — | — | 6 |
| `news_raw` | 正常 | 2,697 | 2026-12-28 | — | — | — | 10 |
| `news_sentiment_daily` | 正常 | 856 | 2026-12-28 | 新浪标记个股 / 词典法 | — | qsearch、factor-compute | 9 |
| `news_sources` | 正常 | 1 | 2026-12-29 | — | — | — | 3 |
| `north_holdings` | 正常 | 21,592 | 2026-12-28 | — | — | qsearch、factor-compute | 7 |
| `north_money` | 已核验 | 2,823 | 2026-12-28 | — | — | factor-compute、backtest、market-diagnostics | 7 |
| `option_daily` | 正常 | 30,240 | 2026-12-28 | SSE and SZSE | — | short-alpha-admission、backtest | — |
| `option_list` | 正常 | 65,964 | 2026-12-29 | — | — | short-alpha-admission | — |
| `option_stats` | 正常 | 176 | 2026-12-28 | — | short-alpha-admission | — | — |
| `performance_forecast` | 正常 | 83,435 | 2026-12-24 | — | — | factor-compute、short-alpha-admission | 9 |
| `pmi_index` | 正常 | 143 | 2026-11-30 | — | — | — | 5 |
| `ppi_data` | 正常 | 143 | 2026-11-30 | — | — | — | 4 |
| `restricted_release` | 正常 | 26,448 | 2026-12-31 | — | — | factor-compute | 6 |
| `revenue_composition` | 正常 | 37,612 | 2026-06-30 | 最近披露期结束的半年报或年报按产品统计 | — | — | 10 |
| `share_structure` | 正常 | 245,378 | 2026-12-28 | — | — | — | 6 |
| `shareholder` | 正常 | 483,053 | 2026-12-25 | — | — | factor-compute、short-alpha-admission | 6 |
| `shibor_rate` | 正常 | 2,968 | 2026-12-28 | — | — | — | 10 |
| `social_financing` | 正常 | 143 | 2026-11-30 | — | — | — | 5 |
| `st_history` | 正常 | 4,301 | 2026-12-28 | — | legacy-forecast、legacy-factors | qsearch、short-alpha-admission | 5 |
| `stk_limit_price` | 已核验 | 12,402,754 | 2026-12-28 | — | short-alpha-admission、legacy-forecast、legacy-factors | qsearch、factor-compute、market-risk-engine | 5 |
| `stock_daily` | 已核验 | 12,115,725 | 2026-12-28 | — | qsearch、factor-compute、short-alpha-admission、market-risk-engine、strategy-builder、legacy-forecast、legacy-factors、legacy-ensemble、backtest | investment-platform | 15 |
| `stock_hot_rank` | 正常 | 200 | 2026-12-28 | — | — | qsearch | 7 |
| `stock_info` | 正常 | 23,726 | 2026-12-29 | — | legacy-forecast、legacy-factors、backtest | qsearch、short-alpha-admission | 8 |
| `stock_minute` | 正常 | 59,500 | 2026-12-28 | latest SSE 50 | — | investment-platform、backtest | 11 |
| `stock_monthly` | 正常 | 11,156 | 2026-11-30 | — | — | — | 11 |
| `stock_news` | 正常 | 1,230 | 2026-12-28 | 新浪快讯明确标记的 A 股 | — | factor-compute | 7 |
| `stock_suspend` | 正常 | 154 | 2026-12-28 | — | legacy-forecast、legacy-factors | qsearch、short-alpha-admission | 5 |
| `stock_valuation` | 已核验 | 12,025,363 | 2026-12-28 | — | market-risk-engine | qsearch、factor-compute、short-alpha-admission | 17 |
| `stock_weekly` | 正常 | 78,021 | 2026-12-25 | — | — | — | 11 |
| `theme_meta` | 正常 | 2,187 | — | — | — | — | 4 |
| `theme_stock` | 正常 | 1,012 | — | rotating 40 boards | — | — | 3 |
| `trading_calendar` | 未到期 | 6,574 | 2027-12-31 | — | qsearch、factor-compute、short-alpha-admission、market-risk-engine、legacy-forecast、legacy-factors、legacy-ensemble、backtest | investment-platform | 4 |
