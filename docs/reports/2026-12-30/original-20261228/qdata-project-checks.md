# QData 消费端核对

> 本页保留实施前的计划或盘点结果。发布后的数据和待复核项见[本轮验收报告](../qdata-delivery.md)。

快照 `snap_20261229031204_8e62f83c2f`，截止 2026-12-28。

本次检查 115 张表和 14 个项目。

已核对分区内容、非空列、交易日与每日股票面板。

表名下的异常范围按原始输入计算。缺少独立的可见时间、证券范围或转换证据时，仍需复核。重复键也可能来自合法修订，不自动删除。

| 项目 | 基础表数 | 基础表待核对 | 扩展表待核对数 | 取数要求 |
|---|---:|---|---:|---|
| qsearch | 3 | adj_factor | 6 | 监控从 2020 年起 / 指数池另需调入前一期成分 |
| factor-compute | 3 | adj_factor、stock_daily | 24 | 按因子预热 / 财报与股东再前取 5 年 / 分析师 2 年 |
| short-alpha-admission | 8 | daily_basic、money_flow、option_stats、stk_limit_price | 13 | 组合从 2021 年起 / 刷新日历前看 21 天 / 逐策略取相应扩展 |
| market-risk-engine | 7 | stock_valuation | 2 | 双池默认 509 个原始交易日 / 至少 433 个 / 财报、行业与权重另取 550 天 |
| strategy-builder | 1 | 无 | 2 | 默认预热 45 个自然日 / 按资产选择日线 |
| etf-strategy-admission | 1 | 无 | 1 | 按独立 ETF bundle 的目录与 known_at 验收 |
| etf-bundle-research | 1 | 无 | 0 | 按 ETF bundle 指定标的和历史范围 |
| investment-platform | 0 | 无 | 3 | 研究后端按任务取数 |
| legacy-forecast | 10 | daily_basic、industry、stk_limit_price | 1 | 2016 起的旧 DuckDB 迁移需求 |
| legacy-factors | 10 | daily_basic、industry、stk_limit_price | 1 | 2016 起的旧 DuckDB 迁移需求 |
| legacy-ensemble | 6 | adj_factor、industry | 0 | 中证 500 历史成分面板 |
| backtest | 5 | 无 | 2 | 按回测资产与频率取数 |
| market-diagnostics | 3 | 无 | 0 | 市场诊断日行情与快照 |
| etf-pool | 2 | 无 | 0 | ETF 上下市及每日成交额 |

## 股票日线交叉检查

每行均以当日实际股价记录为参照。缺失与额外证券按证券和交易日组合计数，未扣除停牌等合理差异。

| 表 | 首日 | 末日 | 交易日 | 缺失 | 额外 | 重复 |
|---|---|---|---:|---:|---:|---:|
| stock_daily | 2015-01-05 | 2026-12-28 | 2913 | 0 | 0 | 0 |
| adj_factor | 2015-01-05 | 2026-12-28 | 2913 | 80,174 | 272,846 | 0 |
| stock_valuation | 2015-01-05 | 2026-12-28 | 2913 | 90,362 | 0 | 0 |
| stk_limit_price | 2015-01-05 | 2026-12-28 | 2913 | 92,144 | 379,173 | 0 |
| daily_basic | 2026-11-27 | 2026-12-28 | 22 | 11,993,036 | 0 | 0 |
| money_flow | 2015-01-05 | 2026-12-28 | 2913 | 342,276 | 545 | 0 |

## 2021 年以来逐年核对

整日缺失按日计，部分缺失仅计有数据的日期。额外证券与缺失证券不互相抵消。

| 表 | 年份 | 整日缺失 | 部分缺失日 | 部分缺失证券日 | 最后缺口 |
|---|---|---:|---:|---:|---|
| adj_factor | 2021 | 0 | 243 | 12,295 | 2021-12-31 |
| adj_factor | 2022 | 0 | 242 | 8,034 | 2022-12-30 |
| adj_factor | 2023 | 0 | 232 | 232 | 2023-12-29 |
| adj_factor | 2024 | 0 | 242 | 242 | 2024-12-31 |
| adj_factor | 2025 | 0 | 26 | 26 | 2025-02-14 |
| stock_valuation | 2021 | 0 | 243 | 23,324 | 2021-12-31 |
| stock_valuation | 2022 | 0 | 242 | 7,654 | 2022-12-30 |
| stk_limit_price | 2021 | 0 | 243 | 23,539 | 2021-12-31 |
| stk_limit_price | 2022 | 0 | 242 | 7,792 | 2022-12-30 |
| daily_basic | 2021 | 243 | 0 | 0 | 2021-12-31 |
| daily_basic | 2022 | 242 | 0 | 0 | 2022-12-30 |
| daily_basic | 2023 | 242 | 0 | 0 | 2023-12-29 |
| daily_basic | 2024 | 242 | 0 | 0 | 2024-12-31 |
| daily_basic | 2025 | 243 | 0 | 0 | 2025-12-31 |
| daily_basic | 2026 | 217 | 0 | 0 | 2026-11-26 |
| money_flow | 2021 | 0 | 243 | 26,599 | 2021-12-31 |
| money_flow | 2022 | 0 | 242 | 32,809 | 2022-12-30 |
| money_flow | 2023 | 0 | 242 | 49,074 | 2023-12-29 |
| money_flow | 2024 | 0 | 242 | 60,691 | 2024-12-31 |
| money_flow | 2025 | 0 | 243 | 65,789 | 2025-12-31 |
| money_flow | 2026 | 0 | 139 | 42,549 | 2026-07-31 |

## 披露日期核对

| 表 | 无效报告日 | 无效披露日 | 时序倒置 |
|---|---:|---:|---:|
| financial_income | 0 | 0 | 0 |
| financial_balance | 0 | 0 | 0 |
| financial_cashflow | 0 | 0 | 0 |
| fina_indicator | 0 | 0 | 0 |
| finance_indicators | 0 | 0 | 0 |
| shareholder | 0 | 203 | 2923 |
| top10_float_shareholders | 缺列 | 缺列 | 缺列 |
| top_shareholders | 缺列 | 缺列 | 缺列 |
| balance_detailed | 0 | 0 | 0 |
| cashflow_detailed | 0 | 0 | 0 |
| income_detailed | 0 | 0 | 0 |

## qsearch

监控从 2020 年起 / 指数池另需调入前一期成分

另核对 无

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| adj_factor | 基础 | 12,308,397 | 2015-01-05 | 2026-12-28 | adj_factor、date、symbol | review_panel_history |
| index_daily | 扩展 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| index_weight | 扩展 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol、weight | 无 |
| industry | 扩展 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、out_date、symbol | all.in_date:absent、all.out_date:absent |
| financial_income | 扩展 | 236,417 | 待核 | 2026-12-23 | net_profit、net_profit_parent、operating_revenue、pub_date、report_date、report_type、symbol | 无 |
| financial_balance | 扩展 | 229,494 | 待核 | 2026-12-23 | accounts_receivable、inventory、pub_date、report_date、report_type、symbol、total_assets、total_liabilities | 无 |
| financial_cashflow | 扩展 | 234,224 | 待核 | 2026-12-23 | financing_cf、investing_cf、operating_cf、pub_date、report_date、report_type、symbol | 无 |
| fina_indicator | 扩展 | 253,748 | 待核 | 2026-12-28 | netprofit_yoy、pub_date、report_date、roe、symbol | 无 |
| stock_valuation | 扩展 | 12,025,363 | 2015-01-05 | 2026-12-28 | date、market_cap、pb_ratio、pe_ttm、pub_date、symbol | 2020.pub_date:all_null、2021.pub_date:all_null、2022.pub_date:all_null、2023.pub_date:all_null、2024.pub_date:all_null、2025.pub_date:all_null、2026.pub_date:undated_rows、review_panel_history |
| stk_limit_price | 扩展 | 12,402,754 | 2015-01-05 | 2026-12-28 | date、limit_down_price、limit_up_price、symbol | review_panel_history |
| daily_basic | 扩展 | 122,689 | 2026-11-27 | 2026-12-28 | circ_mv、date、pb、pe_ttm、symbol、total_mv、turnover_rate、turnover_rate_f | missing_sessions、missing_years、review_panel_history、缺 1672 日，首个 2020-01-02 |
| north_holdings | 扩展 | 21,592 | 待核 | 2026-12-28 | date、holding_ratio、holding_shares、symbol | 无 |
| stock_info | 扩展 | 23,726 | 待核 | 2026-12-29 | fetch_date、industry、list_date、name、symbol | 无 |
| st_history | 扩展 | 4,301 | 待核 | 2026-12-28 | date、is_st、symbol | 无 |
| stock_suspend | 扩展 | 154 | 待核 | 2026-12-28 | date、suspend_type、symbol | 无 |
| finance_indicators | 扩展 | 253,345 | 待核 | 2026-12-28 | pub_date、report_date、roe、symbol | 无 |
| news_sentiment_daily | 扩展 | 856 | 待核 | 2026-12-28 | date、sentiment_mean、symbol | 无 |
| stock_hot_rank | 扩展 | 200 | 待核 | 2026-12-28 | date、hot_rank、symbol | 无 |
| goodwill | 扩展 | 108,934 | 待核 | 2026-09-30 | goodwill、report_date、symbol | 无 |
| concept_member | 扩展 | 3,036 | 待核 | 2026-12-29 | concept_code、fetch_date、include_date、symbol | all.include_date:absent |
| chip_distribution | 扩展 | 122,689 | 待核 | 2026-12-28 | date、symbol、winner_rate | 无 |
| money_flow | 扩展 | 11,773,994 | 2015-01-05 | 2026-12-28 | date、net_inflow、symbol | review_panel_history |
| margin_trading | 扩展 | 6,714,804 | 待核 | 2026-12-25 | date、margin_balance、symbol | 无 |
| dragon_tiger | 扩展 | 204,998 | 待核 | 2026-12-28 | date、net_amount、rank、symbol | 无 |
| index_components | 扩展 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol | 无 |

## factor-compute

按因子预热 / 财报与股东再前取 5 年 / 分析师 2 年

另核对 分析师真实发布版本与双财年、回购计划和公告身份、境内一年期国债、期货结算价与转债条款、外部 ESG 与文本模型输入、股东、跨境资金和指数等字段适配、解禁公告时间、预告更正和撤回状态

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、pre_close、symbol、turnover_rate、volume | 2015.turnover_rate:all_null、2016.turnover_rate:all_null、2017.turnover_rate:all_null、2018.turnover_rate:all_null、2019.turnover_rate:all_null、2020.turnover_rate:all_null、2021.turnover_rate:all_null、2022.turnover_rate:all_null、2023.turnover_rate:all_null、2024.turnover_rate:all_null、2025.turnover_rate:all_null、2026.turnover_rate:all_null |
| adj_factor | 基础 | 12,308,397 | 2015-01-05 | 2026-12-28 | adj_factor、date、symbol | review_panel_history |
| financial_income | 扩展 | 236,417 | 待核 | 2026-12-23 | adjusted_net_profit、admin_expense、asset_impairment_loss、comprehensive_income、credit_impairment_loss、diluted_eps、eps、fair_value_change_income、financial_expense、income_tax_expense、interest_expense、interest_income、invest_income、net_profit、net_profit_cut、net_profit_parent、net_profit_yoy、non_operating_expense、non_operating_income、operate_net_income、operating_cost、operating_profit、operating_revenue、operating_revenue_yoy、pub_date、report_date、report_type、research_expense、sale_expense、symbol、total_operating_cost、total_operating_revenue、total_profit、total_revenue | 2015.credit_impairment_loss:all_null、2015.net_profit_cut:all_null、2015.net_profit_yoy:all_null、2015.operating_revenue_yoy:all_null、2016.credit_impairment_loss:all_null、2016.net_profit_cut:all_null、2016.net_profit_yoy:all_null、2016.operating_revenue_yoy:all_null、2017.credit_impairment_loss:all_null、2017.net_profit_cut:all_null、2017.net_profit_yoy:all_null、2017.operating_revenue_yoy:all_null、2018.credit_impairment_loss:all_null、2018.net_profit_cut:all_null、2018.net_profit_yoy:all_null、2018.operating_revenue_yoy:all_null、2019.credit_impairment_loss:all_null、2019.net_profit_cut:all_null、2019.net_profit_yoy:all_null、2019.operating_revenue_yoy:all_null、2020.credit_impairment_loss:all_null、2020.net_profit_cut:all_null、2020.net_profit_yoy:all_null、2020.operating_revenue_yoy:all_null、2021.credit_impairment_loss:all_null、2021.net_profit_cut:all_null、2021.net_profit_yoy:all_null、2021.operating_revenue_yoy:all_null、2022.credit_impairment_loss:all_null、2022.net_profit_cut:all_null、2022.net_profit_yoy:all_null、2022.operating_revenue_yoy:all_null、2023.credit_impairment_loss:all_null、2023.net_profit_cut:all_null、2023.net_profit_yoy:all_null、2023.operating_revenue_yoy:all_null、2024.credit_impairment_loss:all_null、2024.net_profit_cut:all_null、2024.net_profit_yoy:all_null、2024.operating_revenue_yoy:all_null、2025.credit_impairment_loss:all_null、2025.net_profit_cut:all_null、2025.net_profit_yoy:all_null、2025.operating_revenue_yoy:all_null、2026.credit_impairment_loss:all_null、2026.net_profit_cut:all_null、2026.net_profit_yoy:all_null、2026.operating_revenue_yoy:all_null |
| financial_balance | 扩展 | 229,494 | 待核 | 2026-12-23 | accounts_payable、accounts_receivable、bonds_payable、capital_reserve、cash_equivalents、contract_liabilities、current_assets、current_liabilities、deferred_tax_assets、deferred_tax_liabilities、equity_parent、fixed_assets、goodwill、intangible_assets、inventory、long_term_debt、notes_receivable、other_current_assets、pub_date、report_date、report_type、short_term_loan、surplus_reserve、symbol、total_assets、total_current_assets、total_current_liabilities、total_equity、total_liabilities、total_non_current_assets、total_non_current_liabilities、total_shares、undistributed_profit | 2015.contract_liabilities:all_null、2016.contract_liabilities:all_null、2017.contract_liabilities:all_null |
| financial_cashflow | 扩展 | 234,224 | 待核 | 2026-12-23 | borrow_cash、capex、depreciation_amortization、dividend_interest_cash、employee_cash、financing_cf、free_cash_flow、goods_sale_cash、goods_service_cash、investing_cf、net_increase_cash、operating_cf、pub_date、repay_debt_cash、report_date、report_type、symbol、tax_cash | 无 |
| fina_indicator | 扩展 | 253,748 | 待核 | 2026-12-28 | inventory_turnover、netprofit_cut_yoy、netprofit_yoy、or_yoy、profit_dedt、pub_date、report_date、roe、symbol | 2015.inventory_turnover:all_null、2015.profit_dedt:absent、2016.inventory_turnover:all_null、2016.profit_dedt:absent、2017.inventory_turnover:all_null、2017.profit_dedt:absent、2018.inventory_turnover:all_null、2018.profit_dedt:absent、2019.inventory_turnover:all_null、2019.profit_dedt:absent、2020.inventory_turnover:all_null、2020.profit_dedt:absent、2021.inventory_turnover:all_null、2021.profit_dedt:absent、2022.inventory_turnover:all_null、2022.profit_dedt:absent、2023.inventory_turnover:all_null、2023.profit_dedt:absent、2024.inventory_turnover:all_null、2024.profit_dedt:absent、2025.inventory_turnover:all_null、2025.profit_dedt:absent、2026.inventory_turnover:all_null、2026.profit_dedt:absent |
| index_daily | 扩展 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| index_weight | 扩展 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol、weight | 无 |
| industry | 扩展 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、out_date、symbol | all.in_date:absent、all.out_date:absent |
| repurchase | 扩展 | 62,979 | 待核 | 2026-12-28 | announce_date、repurchase_amount、status、symbol | conflict |
| performance_forecast | 扩展 | 83,435 | 待核 | 2026-12-24 | announce_date、change_ratio_lower、change_ratio_upper、period、symbol | 无 |
| audit_opinion | 扩展 | 40 | 待核 | 2025-12-31 | announce_date、opinion_type、report_date、symbol | all.announce_date:absent |
| equity_pledge | 扩展 | 393 | 待核 | 2026-12-28 | announce_date、pledge_ratio、pledgor、symbol、total_pledge_ratio | all.pledge_ratio:absent、all.total_pledge_ratio:absent、conflict |
| shareholder_changes | 扩展 | 1,095 | 待核 | 2026-12-28 | announce_date、change_shares、direction、shareholder、symbol | all.direction:absent、conflict |
| dragon_tiger_detail | 扩展 | 13,142 | 待核 | 2026-12-28 | broker、buy_amount、date、net_amount、sell_amount、symbol、type | conflict |
| shareholder | 扩展 | 483,053 | 待核 | 2026-12-25 | num_shareholders、num_shareholders_change、num_shareholders_change_pct、pub_date、report_date、symbol | 1900.num_shareholders_change:all_null、1900.num_shareholders_change_pct:all_null、1999.num_shareholders_change:all_null、1999.num_shareholders_change_pct:all_null、2004.num_shareholders_change:all_null、2004.num_shareholders_change_pct:all_null、2010.num_shareholders_change:all_null、2010.num_shareholders_change_pct:all_null、2026.pub_date:undated_rows、review_disclosure_dates |
| top10_float_shareholders | 扩展 | 2,112 | 待核 | 2026-12-24 | holding_ratio、pub_date、rank、report_date、symbol | 2026.pub_date:absent、conflict、review_disclosure_dates |
| stk_limit_price | 扩展 | 12,402,754 | 2015-01-05 | 2026-12-28 | date、limit_down_price、limit_up_price、symbol | review_panel_history |
| stock_valuation | 扩展 | 12,025,363 | 2015-01-05 | 2026-12-28 | circulating_market_cap、date、dv_ratio、dv_ttm、market_cap、pb_ratio、pcf_ratio、pe_ratio、pe_ttm、peg_ratio、ps_ratio、pub_date、symbol、total_shares、turnover_ratio | 2015.pcf_ratio:all_null、2015.peg_ratio:all_null、2015.pub_date:all_null、2016.pcf_ratio:all_null、2016.peg_ratio:all_null、2016.pub_date:all_null、2017.pcf_ratio:all_null、2017.peg_ratio:all_null、2017.pub_date:all_null、2018.pcf_ratio:all_null、2018.peg_ratio:all_null、2018.pub_date:all_null、2019.pcf_ratio:all_null、2019.peg_ratio:all_null、2019.pub_date:all_null、2020.pcf_ratio:all_null、2020.peg_ratio:all_null、2020.pub_date:all_null、2021.pcf_ratio:all_null、2021.peg_ratio:all_null、2021.pub_date:all_null、2022.pcf_ratio:all_null、2022.peg_ratio:all_null、2022.pub_date:all_null、2023.pcf_ratio:all_null、2023.peg_ratio:all_null、2023.pub_date:all_null、2024.pcf_ratio:all_null、2024.peg_ratio:all_null、2024.pub_date:all_null、2025.pcf_ratio:all_null、2025.peg_ratio:all_null、2025.pub_date:all_null、2026.pcf_ratio:all_null、2026.peg_ratio:all_null、2026.pub_date:undated_rows、review_panel_history |
| analyst_forecast | 扩展 | 2,720 | 待核 | 2026-12-29 | eps_mean、forecast_year、num_analysts、report_date、symbol | 2026.num_analysts:absent |
| top_shareholders | 扩展 | 2,458 | 待核 | 2026-12-28 | holding_ratio、pub_date、rank、report_date、symbol | 2026.pub_date:absent、conflict、review_disclosure_dates |
| stock_pledge_detail | 扩展 | 393 | 待核 | 2026-12-28 | announce_date、pledge_ratio、pledgor、symbol、total_shares_pledged | all.pledge_ratio:absent、all.total_shares_pledged:absent、conflict |
| index_daily_basic | 扩展 | 104,345 | 待核 | 2026-12-28 | date、index_code、pe | 无 |
| north_money | 扩展 | 2,823 | 待核 | 2026-12-28 | date、north_net_inflow | 无 |
| north_holdings | 扩展 | 21,592 | 待核 | 2026-12-28 | date、hold_amount、holding_ratio、holding_shares、symbol | 2026.hold_amount:absent |
| money_flow | 扩展 | 11,773,994 | 2015-01-05 | 2026-12-28 | date、large_net_inflow、net_inflow、net_inflow_pct、small_net_inflow、super_large_net_inflow、symbol | review_panel_history |
| margin_trading | 扩展 | 6,714,804 | 待核 | 2026-12-25 | date、margin_balance、margin_buy、margin_repay、symbol | 无 |
| block_trade | 扩展 | 579,447 | 待核 | 2026-12-28 | amount、date、premium_rate、rank、symbol、trade_count、volume | 2015.premium_rate:all_null、2016.premium_rate:all_null、2017.premium_rate:all_null、2018.premium_rate:all_null、2019.premium_rate:all_null、2020.premium_rate:all_null、2021.premium_rate:all_null、2022.premium_rate:all_null、2023.premium_rate:all_null、2024.premium_rate:all_null、2025.premium_rate:all_null、2026.premium_rate:all_null |
| dragon_tiger | 扩展 | 204,998 | 待核 | 2026-12-28 | buy_amount、date、net_amount、rank、sell_amount、symbol | 无 |
| bond_yield | 扩展 | 21 | 待核 | 2026-12-28 | cn_gdp_yoy、date、yield_cn_10y、yield_cn_spread_10_2 | 2026.cn_gdp_yoy:absent、2026.yield_cn_10y:absent、2026.yield_cn_spread_10_2:absent |
| currency_exchange_rate | 扩展 | 21 | 待核 | 2026-12-28 | date、usd_cny | 无 |
| macro_series | 扩展 | 64,108 | 待核 | 2026-12-28 | date、indicator、value | 无 |
| foreign_trade | 扩展 | 16 | 待核 | 2026-11-30 | date、export_yoy、import_yoy、trade_balance | 无 |
| institutional_research | 扩展 | 365 | 待核 | 2026-12-28 | institution、survey_date、symbol | 无 |
| goodwill | 扩展 | 108,934 | 待核 | 2026-09-30 | goodwill、goodwill_impairment、report_date、symbol | 2015.goodwill_impairment:absent、2016.goodwill_impairment:absent、2017.goodwill_impairment:absent、2018.goodwill_impairment:absent、2019.goodwill_impairment:absent、2020.goodwill_impairment:absent、2021.goodwill_impairment:absent、2022.goodwill_impairment:absent、2023.goodwill_impairment:absent、2024.goodwill_impairment:absent、2025.goodwill_impairment:absent、2026.goodwill_impairment:absent |
| concept_member | 扩展 | 3,036 | 待核 | 2026-12-29 | concept_code、fetch_date、include_date、symbol | all.include_date:absent |
| broker_recommend | 扩展 | 86 | 待核 | 2026-12-27 | broker、month、symbol | 无 |
| gold_price | 扩展 | 22 | 待核 | 2026-12-28 | date、gold_price_cny、gold_price_usd | 2026.gold_price_usd:absent |
| ah_premium | 扩展 | 4,642 | 待核 | 2026-12-28 | date、premium_rate、symbol | 无 |
| chip_distribution | 扩展 | 122,689 | 待核 | 2026-12-28 | date、symbol、winner_rate | 无 |
| commodity_futures_daily | 扩展 | 24,045 | 待核 | 2026-12-28 | close、date、open_interest、symbol | 无 |
| convert_bond_hist | 扩展 | 790,430 | 待核 | 2026-12-28 | close、date、symbol | 无 |
| stock_news | 扩展 | 1,230 | 待核 | 2026-12-28 | pub_date、source_id、symbol、title | 无 |
| news_sentiment_daily | 扩展 | 856 | 待核 | 2026-12-28 | date、news_volume、positive_ratio、sentiment_mean、sentiment_std、sentiment_zscore、source_count、symbol | 2026.sentiment_zscore:all_null |
| restricted_release | 扩展 | 26,448 | 待核 | 2026-12-31 | release_date、release_shares、symbol | 无 |

## short-alpha-admission

组合从 2021 年起 / 刷新日历前看 21 天 / 逐策略取相应扩展

另核对 SAA 端换手率单位、净额字段和股票池适配、指数调整公告及可见时间、美股 SPY 与 CBOE VIX 的开盘前可见版本、龙虎榜事件身份、流通市值与机构标志

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| index_daily | 基础 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| index_weight | 基础 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol、weight | 无 |
| stk_limit_price | 基础 | 12,402,754 | 2015-01-05 | 2026-12-28 | date、limit_down_price、limit_up_price、symbol | review_panel_history |
| daily_basic | 基础 | 122,689 | 2026-11-27 | 2026-12-28 | circ_mv、date、pb、symbol、turnover_rate_f | missing_sessions、missing_years、review_panel_history、缺 1429 日，首个 2021-01-04 |
| money_flow | 基础 | 11,773,994 | 2015-01-05 | 2026-12-28 | date、net_inflow、net_mf_volume_shares、symbol | 2021.net_mf_volume_shares:absent、2022.net_mf_volume_shares:absent、2023.net_mf_volume_shares:absent、2024.net_mf_volume_shares:absent、2025.net_mf_volume_shares:absent、2026.net_mf_volume_shares:absent、review_panel_history |
| option_stats | 基础 | 176 | 2026-11-27 | 2026-12-28 | date、pcr_volume、underlying_code | missing_sessions、missing_years、缺 1429 日，首个 2021-01-04 |
| stock_info | 扩展 | 23,726 | 待核 | 2026-12-29 | delist_date、fetch_date、list_date、name、symbol | 无 |
| name_history | 扩展 | 14,302 | 待核 | 2026-12-28 | effective_date、new_name、symbol | 无 |
| stock_suspend | 扩展 | 154 | 待核 | 2026-12-28 | date、suspend_type、symbol | 无 |
| st_history | 扩展 | 4,301 | 待核 | 2026-12-28 | date、is_st、symbol | 无 |
| shareholder | 扩展 | 483,053 | 待核 | 2026-12-25 | num_shareholders、pub_date、report_date、symbol | 2026.pub_date:undated_rows、review_disclosure_dates |
| top10_float_shareholders | 扩展 | 2,112 | 待核 | 2026-12-24 | holding_ratio、pub_date、rank、report_date、symbol | 2026.pub_date:absent、conflict、review_disclosure_dates |
| etf_hist | 扩展 | 2,908,074 | 2015-01-05 | 2026-12-28 | adj_factor、amount、close、date、etf_code、high、low、open、volume | 无 |
| repurchase | 扩展 | 62,979 | 待核 | 2026-12-28 | announce_date、repurchase_amount、status、symbol | conflict |
| performance_forecast | 扩展 | 83,435 | 待核 | 2026-12-24 | announce_date、change_ratio_lower、change_ratio_upper、period、symbol | 无 |
| audit_opinion | 扩展 | 40 | 待核 | 2025-12-31 | announce_date、opinion_type、report_date、symbol | all.announce_date:absent |
| equity_pledge | 扩展 | 393 | 待核 | 2026-12-28 | announce_date、pledge_ratio、pledgor、symbol、total_pledge_ratio | all.pledge_ratio:absent、all.total_pledge_ratio:absent、conflict |
| shareholder_changes | 扩展 | 1,095 | 待核 | 2026-12-28 | announce_date、change_shares、direction、shareholder、symbol | all.direction:absent、conflict |
| dragon_tiger_detail | 扩展 | 13,142 | 待核 | 2026-12-28 | broker、buy_amount、date、net_amount、sell_amount、symbol、type | conflict |
| financial_income | 扩展 | 236,417 | 待核 | 2026-12-23 | net_profit、net_profit_parent、operating_revenue、pub_date、report_date、report_type、symbol | 无 |
| financial_balance | 扩展 | 229,494 | 待核 | 2026-12-23 | accounts_receivable、inventory、pub_date、report_date、report_type、symbol、total_assets、total_liabilities | 无 |
| financial_cashflow | 扩展 | 234,224 | 待核 | 2026-12-23 | financing_cf、investing_cf、operating_cf、pub_date、report_date、report_type、symbol | 无 |
| fina_indicator | 扩展 | 253,748 | 待核 | 2026-12-28 | netprofit_yoy、ocf_to_profit、pub_date、report_date、roe_waa、symbol | 2015.ocf_to_profit:absent、2015.roe_waa:absent、2016.ocf_to_profit:absent、2016.roe_waa:absent、2017.ocf_to_profit:absent、2017.roe_waa:absent、2018.ocf_to_profit:absent、2018.roe_waa:absent、2019.ocf_to_profit:absent、2019.roe_waa:absent、2020.ocf_to_profit:absent、2020.roe_waa:absent、2021.ocf_to_profit:absent、2021.roe_waa:absent、2022.ocf_to_profit:absent、2022.roe_waa:absent、2023.ocf_to_profit:absent、2023.roe_waa:absent、2024.ocf_to_profit:absent、2024.roe_waa:absent、2025.ocf_to_profit:absent、2025.roe_waa:absent、2026.ocf_to_profit:absent、2026.roe_waa:absent |
| top_shareholders | 扩展 | 2,458 | 待核 | 2026-12-28 | holding_ratio、pub_date、rank、report_date、symbol | 2026.pub_date:absent、conflict、review_disclosure_dates |
| ah_premium | 扩展 | 4,642 | 待核 | 2026-12-28 | date、premium_rate、symbol | 无 |
| stock_valuation | 扩展 | 12,025,363 | 2015-01-05 | 2026-12-28 | circulating_market_cap、date、pb_ratio、pub_date、symbol | 2021.pub_date:all_null、2022.pub_date:all_null、2023.pub_date:all_null、2024.pub_date:all_null、2025.pub_date:all_null、2026.pub_date:undated_rows、review_panel_history |
| dragon_tiger | 扩展 | 204,998 | 待核 | 2026-12-28 | buy_amount、date、net_amount、rank、sell_amount、symbol | 无 |
| finance_indicators | 扩展 | 253,345 | 待核 | 2026-12-28 | net_profit_yoy、pub_date、report_date、roe、symbol | 2015.net_profit_yoy:absent、2016.net_profit_yoy:absent、2017.net_profit_yoy:absent、2018.net_profit_yoy:absent、2019.net_profit_yoy:absent、2020.net_profit_yoy:absent、2021.net_profit_yoy:absent、2022.net_profit_yoy:absent、2023.net_profit_yoy:absent、2024.net_profit_yoy:absent、2025.net_profit_yoy:absent、2026.net_profit_yoy:absent |
| industry | 扩展 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l2、out_date、symbol | all.in_date:absent、all.out_date:absent |
| option_daily | 扩展 | 30,240 | 待核 | 2026-12-28 | date、ts_code、volume | 无 |
| option_list | 扩展 | 65,964 | 待核 | 2026-12-29 | call_put、fetch_date、ts_code、underlying | 无 |
| fund_portfolio | 扩展 | 1,765 | 待核 | 2026-09-30 | date、fund_code、symbol、weight | conflict |

## market-risk-engine

双池默认 509 个原始交易日 / 至少 433 个 / 财报、行业与权重另取 550 天

另核对 需核实独立历史修订及换手单位

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| index_daily | 基础 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| index_weight | 基础 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol、weight | 无 |
| stock_valuation | 基础 | 12,025,363 | 2015-01-05 | 2026-12-28 | date、dv_ttm、market_cap、pb_ratio、pe_ttm、pub_date、symbol、turnover_ratio | 2015.pub_date:all_null、2016.pub_date:all_null、2017.pub_date:all_null、2018.pub_date:all_null、2019.pub_date:all_null、2020.pub_date:all_null、2021.pub_date:all_null、2022.pub_date:all_null、2023.pub_date:all_null、2024.pub_date:all_null、2025.pub_date:all_null、2026.pub_date:undated_rows、review_panel_history |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、pre_close、symbol | 无 |
| industry | 基础 | 17,688 | 待核 | 2026-12-29 | fetch_date、industry_l1、symbol | 无 |
| fina_indicator | 基础 | 253,748 | 待核 | 2026-12-28 | netprofit_yoy、pub_date、report_date、roe、symbol | 无 |
| stk_limit_price | 扩展 | 12,402,754 | 2015-01-05 | 2026-12-28 | date、limit_down_price、limit_up_price、symbol | review_panel_history |
| money_flow | 扩展 | 11,773,994 | 2015-01-05 | 2026-12-28 | date、net_inflow、symbol | review_panel_history |
| analyst_forecast | 扩展 | 2,720 | 待核 | 2026-12-29 | eps_mean、report_date、symbol | 无 |

## strategy-builder

默认预热 45 个自然日 / 按资产选择日线

另核对 无

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、close、date、symbol | 无 |
| etf_hist | 扩展 | 2,908,074 | 2015-01-05 | 2026-12-28 | adj_factor、amount、close、date、etf_code、high、low、open、volume | 无 |
| industry | 扩展 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、out_date、symbol | all.in_date:absent、all.out_date:absent |
| index_daily | 扩展 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| adj_factor | 扩展 | 12,308,397 | 2015-01-05 | 2026-12-28 | adj_factor、date、symbol | review_panel_history |

## etf-strategy-admission

按独立 ETF bundle 的目录与 known_at 验收

另核对 境内国债曲线、独立 instrument_master 与 bundle 清单、跨境日历和公司行为

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| etf_hist | 基础 | 2,908,074 | 2015-01-05 | 2026-12-28 | adj_factor、amount、close、date、etf_code、high、low、open、volume | 无 |
| index_daily | 扩展 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| fund_nav | 扩展 | 47,645 | 待核 | 2026-12-28 | ann_date、date、fund_code、nav | 无 |
| etf_share_flow | 扩展 | 38,401 | 待核 | 2026-12-28 | ann_date、date、etf_code、fd_share | 无 |
| etf_nav_premium | 扩展 | 45,718 | 待核 | 2026-12-28 | ann_date、date、etf_code、premium_rate、unit_nav | 无 |
| etf_option_iv_surface | 扩展 | 176 | 待核 | 2026-12-28 | atm_iv、date、pcr_oi、pcr_vol、underlying_code | 无 |
| currency_exchange_rate | 扩展 | 21 | 待核 | 2026-12-28 | date、usd_cny | 无 |
| bond_yield | 扩展 | 21 | 待核 | 2026-12-28 | date、yield_cn_10y、yield_us_10y | 2026.yield_cn_10y:absent |
| index_valuation | 扩展 | 836 | 待核 | 2026-12-28 | date、index_code、pe | 无 |

## etf-bundle-research

按 ETF bundle 指定标的和历史范围

另核对 独立 bundle 的 known_at、标的目录与摘要

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| etf_hist | 基础 | 2,908,074 | 2015-01-05 | 2026-12-28 | close、date、etf_code、high、low | 无 |

## investment-platform

研究后端按任务取数

另核对 历史期权买卖报价、港股公司行为与两市日历、股指期货合约与结算

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 扩展 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 扩展 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| financial_income | 扩展 | 236,417 | 待核 | 2026-12-23 | net_profit、net_profit_parent、operating_revenue、pub_date、report_date、report_type、symbol | 无 |
| financial_balance | 扩展 | 229,494 | 待核 | 2026-12-23 | accounts_receivable、inventory、pub_date、report_date、report_type、symbol、total_assets、total_liabilities | 无 |
| financial_cashflow | 扩展 | 234,224 | 待核 | 2026-12-23 | financing_cf、investing_cf、operating_cf、pub_date、report_date、report_type、symbol | 无 |
| fina_indicator | 扩展 | 253,748 | 待核 | 2026-12-28 | netprofit_yoy、pub_date、report_date、roe、symbol | 无 |
| etf_hist | 扩展 | 2,908,074 | 2015-01-05 | 2026-12-28 | adj_factor、amount、close、date、etf_code、high、low、open、volume | 无 |
| index_daily | 扩展 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| fund_nav | 扩展 | 47,645 | 待核 | 2026-12-28 | ann_date、date、fund_code、nav | 无 |
| etf_share_flow | 扩展 | 38,401 | 待核 | 2026-12-28 | ann_date、date、etf_code、fd_share | 无 |
| etf_nav_premium | 扩展 | 45,718 | 待核 | 2026-12-28 | ann_date、date、etf_code、premium_rate、unit_nav | 无 |
| etf_option_iv_surface | 扩展 | 176 | 待核 | 2026-12-28 | atm_iv、date、pcr_oi、pcr_vol、underlying_code | 无 |
| currency_exchange_rate | 扩展 | 21 | 待核 | 2026-12-28 | date、usd_cny | 无 |
| bond_yield | 扩展 | 21 | 待核 | 2026-12-28 | date、yield_cn_10y、yield_us_10y | 2026.yield_cn_10y:absent |
| index_valuation | 扩展 | 836 | 待核 | 2026-12-28 | date、index_code、pe | 无 |
| industry | 扩展 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、out_date、symbol | all.in_date:absent、all.out_date:absent |
| stock_announcement | 扩展 | 2,329 | 待核 | 2026-12-28 | announce_date、symbol、title | conflict |
| convert_bond_hist | 扩展 | 790,430 | 待核 | 2026-12-28 | close、date、symbol | 无 |
| stock_minute | 扩展 | 59,500 | 待核 | 2026-12-28 | close、date、freq、symbol、time、volume | 无 |

## legacy-forecast

2016 起的旧 DuckDB 迁移需求

另核对 无

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| stock_info | 基础 | 23,726 | 待核 | 2026-12-29 | delist_date、fetch_date、list_date、name、symbol | 无 |
| name_history | 基础 | 14,302 | 待核 | 2026-12-28 | effective_date、new_name、symbol | 无 |
| stock_suspend | 基础 | 154 | 待核 | 2026-12-28 | date、suspend_type、symbol | 无 |
| st_history | 基础 | 4,301 | 待核 | 2026-12-28 | date、is_st、symbol | 无 |
| stk_limit_price | 基础 | 12,402,754 | 2015-01-05 | 2026-12-28 | date、limit_down_price、limit_up_price、symbol | review_panel_history |
| daily_basic | 基础 | 122,689 | 2026-11-27 | 2026-12-28 | circulating_shares、date、symbol、turnover_rate | missing_sessions、missing_years、review_panel_history、缺 2647 日，首个 2016-01-04 |
| index_daily | 基础 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| industry | 基础 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、industry_l2、industry_l3、out_date、symbol | all.in_date:absent、all.out_date:absent |
| adj_factor | 扩展 | 12,308,397 | 2015-01-05 | 2026-12-28 | adj_factor、date、symbol | review_panel_history |

## legacy-factors

2016 起的旧 DuckDB 迁移需求

另核对 无

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| stock_info | 基础 | 23,726 | 待核 | 2026-12-29 | delist_date、fetch_date、list_date、name、symbol | 无 |
| name_history | 基础 | 14,302 | 待核 | 2026-12-28 | effective_date、new_name、symbol | 无 |
| stock_suspend | 基础 | 154 | 待核 | 2026-12-28 | date、suspend_type、symbol | 无 |
| st_history | 基础 | 4,301 | 待核 | 2026-12-28 | date、is_st、symbol | 无 |
| stk_limit_price | 基础 | 12,402,754 | 2015-01-05 | 2026-12-28 | date、limit_down_price、limit_up_price、symbol | review_panel_history |
| daily_basic | 基础 | 122,689 | 2026-11-27 | 2026-12-28 | circulating_shares、date、symbol、turnover_rate | missing_sessions、missing_years、review_panel_history、缺 2647 日，首个 2016-01-04 |
| index_daily | 基础 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| industry | 基础 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、industry_l2、industry_l3、out_date、symbol | all.in_date:absent、all.out_date:absent |
| adj_factor | 扩展 | 12,308,397 | 2015-01-05 | 2026-12-28 | adj_factor、date、symbol | review_panel_history |

## legacy-ensemble

中证 500 历史成分面板

另核对 无

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| adj_factor | 基础 | 12,308,397 | 2015-01-05 | 2026-12-28 | adj_factor、date、symbol | review_panel_history |
| industry | 基础 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、out_date、symbol | all.in_date:absent、all.out_date:absent |
| index_weight | 基础 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol、weight | 无 |
| fina_indicator | 基础 | 253,748 | 待核 | 2026-12-28 | netprofit_yoy、pub_date、report_date、roe、symbol | 无 |

## backtest

按回测资产与频率取数

另核对 ETF 与 LOF 分钟行情、LOF 日线

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| trading_calendar | 基础 | 6,574 | 2010-01-04 | 2027-12-31 | date、fetch_date、is_trading_day | 无 |
| stock_daily | 基础 | 12,115,725 | 2015-01-05 | 2026-12-28 | adjust、amount、close、date、high、low、open、symbol、volume | 无 |
| index_daily | 基础 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| index_weight | 基础 | 655,997 | 待核 | 2026-11-30 | date、index_code、symbol、weight | 无 |
| stock_info | 基础 | 23,726 | 待核 | 2026-12-29 | fetch_date、list_date、name、symbol | 无 |
| etf_hist | 扩展 | 2,908,074 | 2015-01-05 | 2026-12-28 | adj_factor、amount、close、date、etf_code、high、low、open、volume | 无 |
| industry | 扩展 | 17,688 | 待核 | 2026-12-29 | fetch_date、in_date、industry_l1、out_date、symbol | all.in_date:absent、all.out_date:absent |
| stock_minute | 扩展 | 59,500 | 待核 | 2026-12-28 | close、date、freq、symbol、time、volume | 无 |
| call_auction | 扩展 | 200 | 待核 | 2026-12-28 | date、price、symbol、time、volume | 无 |
| north_money | 扩展 | 2,823 | 待核 | 2026-12-28 | date、north_net_inflow | 无 |
| money_flow | 扩展 | 11,773,994 | 2015-01-05 | 2026-12-28 | date、net_inflow、symbol | review_panel_history |
| finance_indicators | 扩展 | 253,345 | 待核 | 2026-12-28 | pub_date、report_date、roe、symbol | 无 |
| convert_bond_hist | 扩展 | 790,430 | 待核 | 2026-12-28 | close、date、symbol | 无 |
| option_daily | 扩展 | 30,240 | 待核 | 2026-12-28 | close、date、ts_code | 无 |

## market-diagnostics

市场诊断日行情与快照

另核对 供应商行业资金流排行

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| index_daily | 基础 | 91,998 | 2015-01-05 | 2026-12-28 | close、date、index_code | 无 |
| market_spot | 基础 | 122,689 | 待核 | 2026-12-28 | close、date、symbol | 无 |
| industry_daily | 基础 | 1,529,899 | 待核 | 2026-12-28 | close、date、industry_code | 无 |
| north_money | 扩展 | 2,823 | 待核 | 2026-12-28 | date、north_net_inflow | 无 |

## etf-pool

ETF 上下市及每日成交额

另核对 无

| 来源 | 分类 | 历史行数 | 可观测起点 | 最近记录 | 字段 | 异常 |
|---|---|---:|---|---|---|---|
| etf_hist | 基础 | 2,908,074 | 2015-01-05 | 2026-12-28 | amount、close、date、etf_code | 无 |
| etf_list | 基础 | 12,311 | 待核 | 2026-12-29 | delist_date、etf_code、fetch_date、listing_date | 无 |
