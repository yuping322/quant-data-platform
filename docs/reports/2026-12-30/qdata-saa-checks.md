# 组合 52 个启用策略的数据核对

[返回本轮验收报告](qdata-delivery.md) · [全部报告](../README.md)

配置 `unified_portfolio_v1`，使用快照 `snap_20261229193414_7fbb998bef`。已核对分区内容、非空列、交易日与每日股票面板。

起点是所需日线中最晚的首条记录，仅说明从该日才可能同时存在。实际可用日需扣除缺口、加入预热、验证股票池和可见时刻，未经验证的策略均未放行。

每日指标自 2016-01-04 起覆盖沪深参考股票，.BJ 缺口仍待复核。期权历史 2025-03-31 至 05-28 有 39 个缺行情日，2026-11-27 至 12-28 有 22 条统计冲突。使用历史行业需另外核实当时可见性。

| 策略 | 卡片输入 | 日线起点下限 | 表级缺口或复核项 | 另需证据 |
|---|---|---|---|---|
| alpha_governor_cluster_v9 | daily_basic、industry_pit、stock_basic、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性、静态目录不证明历史状态 |
| alpha_governor_fortress_v8 | daily_basic、fina_indicator、industry_pit、stock_basic、stock_daily | 2016-01-04 | daily_basic、fina_indicator | 需逐日二级行业可见性、静态目录不证明历史状态 |
| alpha_governor_multiasset_3sleeve_v8 | daily_basic、fund_daily、stock_daily | 2016-01-04 | daily_basic | 基金行情适用范围需单独确认 |
| alpha_governor_v101_hybrid | daily_basic、industry_pit、stock_basic、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性、静态目录不证明历史状态 |
| board_reject_rebound_v1 | benchmark_csi1000、stk_limit、stock_daily | 2015-01-05 | stk_limit_price | 无 |
| c7_regime_adaptive_v1 | benchmark_csi1000、daily_basic、fina_indicator、stock_daily | 2016-01-04 | daily_basic、fina_indicator | 无 |
| cgo_disposition_v1 | daily_basic、stk_limit、stock_daily | 2016-01-04 | daily_basic、stk_limit_price | 无 |
| cgo_disposition_v1_d10 | daily_basic、stk_limit、stock_daily | 2016-01-04 | daily_basic、stk_limit_price | 无 |
| cgo_disposition_v1_d15 | daily_basic、stk_limit、stock_daily | 2016-01-04 | daily_basic、stk_limit_price | 无 |
| csi500_ind_pv_val_20d_v1 | daily_basic、industry_pit、stock_daily、universe_csi500_pit | 2016-01-04 | daily_basic | 起点前一期权重、需逐日二级行业可见性 |
| csi500_micro_brar_gate_30d_v1 | daily_basic、industry_pit、lhb_detail_summary、moneyflow、stock_basic、stock_daily、universe_csi500_pit | 2016-01-04 | daily_basic、dragon_tiger_detail、money_flow | 事件身份与机构标识、起点前一期权重、需逐日二级行业可见性、静态目录不证明历史状态 |
| dyn_c2c3_midcore_sqrtcap_30d_v1 | daily_basic、industry_pit、stock_basic、stock_daily、universe_csi1000_pit、universe_csi300_pit、universe_csi500_pit | 2016-01-04 | daily_basic | 起点前一期权重、需逐日二级行业可见性、静态目录不证明历史状态 |
| e5c | daily_basic、industry_pit、st_flags_pit、stk_limit、stock_daily、universe_csi1000_pit | 2016-01-04 | daily_basic、stk_limit_price | 名称状态有效期、起点前一期权重、需逐日二级行业可见性 |
| etf_us_overnight_panic_c2_v1 | cboe_vix_daily_pit、etf_daily、us_spy_daily_pit | 2015-01-05 | 无 | ETF 标的与折算、缺 SPY 可见时刻与版本、缺 VIX 可见时刻与版本 |
| f7_f15_resonance | moneyflow、stock_daily | 2015-01-05 | money_flow | 无 |
| f7_f15_resonance_v8 | benchmark_csi1000、moneyflow、stock_daily | 2015-01-05 | money_flow | 无 |
| flow_calm_flow_turn | daily_basic、moneyflow、stock_daily | 2016-01-04 | daily_basic、money_flow | 无 |
| idx_rebal_semiannual_v1 | index_rebalance_announcements_pit、st_flags_pit、stock_daily | 2015-01-05 | 无 | 名称状态有效期、缺指数调样原公告 |
| ind_neutral_val_lowvol_20d_v1 | daily_basic、industry_pit、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性 |
| industry_composite_rotation_v1 | daily_basic、fina_indicator、industry_pit、stock_daily | 2016-01-04 | daily_basic、fina_indicator | 需逐日二级行业可见性 |
| industry_heat | benchmark_csi1000、daily_basic、industry_pit、option_pcr、stk_limit、stock_daily | 2021-01-04 | daily_basic、option_stats、stk_limit_price | 需核合约与标的覆盖、需逐日二级行业可见性 |
| industry_heat_v3 | benchmark_csi1000、daily_basic、industry_pit、option_pcr、stk_limit、stock_daily | 2021-01-04 | daily_basic、option_stats、stk_limit_price | 需核合约与标的覆盖、需逐日二级行业可见性 |
| industry_heat_v3r1 | benchmark_csi1000、daily_basic、industry_pit、option_pcr、stk_limit、stock_daily | 2021-01-04 | daily_basic、option_stats、stk_limit_price | 需核合约与标的覆盖、需逐日二级行业可见性 |
| industry_heat_v4 | benchmark_csi1000、daily_basic、industry_pit、moneyflow、option_pcr、stk_limit、stock_daily | 2021-01-04 | daily_basic、money_flow、option_stats、stk_limit_price | 需核合约与标的覆盖、需逐日二级行业可见性 |
| industry_reversal_v1 | industry_pit、stock_daily | 2015-01-05 | 无 | 需逐日二级行业可见性 |
| linear_trend_momentum_v1 | stock_daily | 2015-01-05 | 无 | 无 |
| ma_consolidation_breakout_v1 | daily_basic、stock_daily | 2016-01-04 | daily_basic | 无 |
| max_lottery_demand_v1 | stk_limit、stock_daily | 2015-01-05 | stk_limit_price | 无 |
| micro_cap_core_v2 | daily_basic、fina_indicator、st_flags_pit、stk_limit、stock_daily | 2016-01-04 | daily_basic、fina_indicator、stk_limit_price | 名称状态有效期 |
| micro_cap_core_v3 | daily_basic、fina_indicator、st_flags_pit、stk_limit、stock_basic、stock_daily | 2016-01-04 | daily_basic、fina_indicator、stk_limit_price | 名称状态有效期、静态目录不证明历史状态 |
| moneyflow_confirm | moneyflow、stock_daily | 2015-01-05 | money_flow | 无 |
| panic_rebound_v1 | daily_basic、stock_daily | 2016-01-04 | daily_basic | 无 |
| pead_profit_gap_v1 | fina_indicator、industry_pit、stock_daily | 2015-01-05 | fina_indicator | 需逐日二级行业可见性 |
| quality_cashflow_lowvol_v1 | daily_basic、fina_indicator、stock_daily | 2016-01-04 | daily_basic、fina_indicator | 无 |
| regime_continuous_allocation_v1 | benchmark_csi1000、daily_basic、fina_indicator、stock_daily | 2016-01-04 | daily_basic、fina_indicator | 无 |
| regime_timing_sleeve_v1 | benchmark_csi1000、daily_basic、stock_daily | 2016-01-04 | daily_basic | 无 |
| right_trend_quality_mom_20d_v1 | daily_basic、industry_pit、stock_basic、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性、静态目录不证明历史状态 |
| right_trend_spear_top8_10d_v1 | daily_basic、industry_pit、stock_basic、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性、静态目录不证明历史状态 |
| rolling_ic_fusion_v5_clean | benchmark_zz500、industry_pit、stock_daily | 2015-01-05 | 无 | 需逐日二级行业可见性 |
| small_cap_pv_gdhs_v2 | daily_basic、fina_indicator、gdhs_daily、industry_pit、st_flags_pit、stk_limit、stock_daily | 2016-01-04 | daily_basic、fina_indicator、shareholder、stk_limit_price | 名称状态有效期、股东披露生效日、需逐日二级行业可见性 |
| small_val_lowvol_rev_20d_v1 | daily_basic、industry_pit、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性 |
| sniper_panic_pcr_breadth_v1 | benchmark_csi1000、daily_basic、fina_indicator、option_pcr、stock_daily | 2021-01-04 | daily_basic、fina_indicator、option_stats | 需核合约与标的覆盖 |
| stratified_multifactor_v8b | daily_basic、industry_pit、stock_basic、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性、静态目录不证明历史状态 |
| structure_repair | daily_basic、stock_daily | 2016-01-04 | daily_basic | 无 |
| structure_repair_buf_v1 | daily_basic、st_flags_pit、stk_limit、stock_daily、universe_csi1000_pit | 2016-01-04 | daily_basic、stk_limit_price | 名称状态有效期、起点前一期权重 |
| structure_repair_d15 | daily_basic、stk_limit、stock_daily | 2016-01-04 | daily_basic、stk_limit_price | 无 |
| sue_pead_v1 | fina_indicator、stock_daily | 2015-01-05 | fina_indicator | 无 |
| true_sue_v1 | fina_indicator、stock_daily | 2015-01-05 | fina_indicator | 无 |
| val_lowvol_liquid_20d_v1 | daily_basic、industry_pit、stock_daily | 2016-01-04 | daily_basic | 需逐日二级行业可见性 |
| zhihu_momentum_fusion | daily_basic、gdhs_daily、stock_daily | 2016-01-04 | daily_basic、shareholder | 股东披露生效日 |
| zz1800_div_lowto_capwt_30d_v1 | daily_basic、industry_pit、stock_basic、stock_daily、universe_csi1000_pit、universe_csi300_pit、universe_csi500_pit | 2016-01-04 | daily_basic | 起点前一期权重、需逐日二级行业可见性、静态目录不证明历史状态 |
| zz800_core4_sqrtcap_30d_v1 | daily_basic、industry_pit、stock_basic、stock_daily、universe_csi300_pit、universe_csi500_pit | 2016-01-04 | daily_basic | 起点前一期权重、需逐日二级行业可见性、静态目录不证明历史状态 |
