# 理杏仁 API 字段映射大全

> **定位**：理杏仁 API 原始字段 → 项目标准字段的统一映射表。
> 所有 `lixinger_adapter.py` 中的方法必须引用此文档定义的标准字段名。
> 新增 API 方法时，先在此文档注册映射，再写代码。

## 命名规范

| 维度 | 规范 | 示例 |
|------|------|------|
| 原始字段 | 保留理杏仁 API 原始名（camelCase 或 snake_case 混合） | `pe_ttm`, `shareholdingsMoney` |
| 标准字段 | 统一 `/^[a-z][a-z0-9_]*$/`（snake_case），语义完整 | `pe_ratio`, `dividend_yield` |
| date 列 | 统一保留 `"date"`，表示数据的时间索引 | `date` |
| symbol 列 | 统一保留 `"symbol"`，表示证券代码 | `symbol` |
| 数值单位 | 所有价格/金额字段统一为**元**，比率为**小数**（0.05 = 5%） | |

## 端点索引

| API 端点 | 对应 `abstract_data_source` 方法 | 优先级 |
|----------|-------------------------------|--------|
| `cn/company/candlestick` | `get_stock_daily` | **P0** |
| `cn/company/fundamental/non_financial` | `get_valuation`, `get_finance_indicators` | **P0** |
| `cn/company/fs/non_financial` | `get_financial` | **P0** |
| `cn/company/dividend` | `get_dividend` | **P0** |
| `cn/company/margin-trading-and-securities-lending` | `get_margin_trading` | **P0** |
| `cn/index/candlestick` | `get_index_daily` | **P1** |
| `cn/index/fundamental` | `get_index_valuation` | **P1** |
| `cn/index/constituents` | `get_concept_constituents` | P2 |
| `cn/index/mutual-market` | `get_north_money` | P2 |
| `cn/company/shareholders-num` | `get_shareholder_data` | **P1** |
| `cn/company/trading-abnormal` | `get_dragon_tiger_list`, `get_dragon_tiger_summary` | P2 |
| `cn/company/block-deal` | `get_block_deal`, `get_block_deal_summary` | P2 |
| `cn/company/pledge` | `get_equity_pledge` | P2 |
| `cn/company/equity-change` | `get_restricted_release` | P2 |
| `cn/company/announcement` | `get_repurchase_data`, `get_performance_forecast`, `get_performance_express` | P2 |
| `cn/company/industries` | `get_industry_classification` | **P1** |
| `cn/company/profile` | `get_stock_info` | **P1** |
| `cn/fund` | `get_etf_list`, `get_lof_list` | P2 |
| `cn/fund/candlestick` | `get_etf_hist` | P2 |
| `cn/fund/net-value` | `get_fund_nav` | P2 |
| `cn/fund/shareholdings` | `get_fund_portfolio` | P2 |
| `hk/index/hot/mm_ah` | `get_ah_premium` | P3 |
| `macro/interest-rates` | `get_bond_yield`, `get_shibor_rate` | **P1** |
| `macro/price-index` | `get_cpi_data`, `get_ppi_data`, `get_pmi_index` | **P1** |
| `macro/money-supply` | `get_m2_supply` | **P1** |
| `macro/gdp` | `get_gdp` | **P1** |
| `macro/gold-price` | `get_gold_price` | P2 |
| `macro/crude-oil` | `get_crude_oil` | P2 |
| `macro/social-financing` | `get_social_financing` | P2 |
| `macro/foreign-trade` | `get_foreign_trade` | P2 |
| `macro/currency-exchange-rate` | `get_currency_exchange_rate` | P2 |

---

# 个股 API

## `cn/company/candlestick` — 日 K 线

**对应方法**：`get_stock_daily`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 交易日（指数） |
| `open` | `open` | float | 开盘价 |
| `high` | `high` | float | 最高价 |
| `low` | `low` | float | 最低价 |
| `close` | `close` | float | 收盘价 |
| `volume` | `volume` | float | 成交量（股） |
| `amount` | `amount` | float | 成交额（元） |
| `change` | `change_pct` | float | 涨跌幅（小数，0.05 = 5%） |
| `to_r` | `turnover_rate` | float | 换手率（小数，0.05 = 5%） |
| `complexFactor` | — | float | 复权因子（内部使用，不暴露） |
| `stockCode` | — | str | 请求时已知，丢弃 |

---

## `cn/company/fundamental/non_financial` — 估值与市场数据

**对应方法**：`get_valuation`, `get_finance_indicators`

### 估值指标（`get_valuation` 使用的 metricsList 子集）

> ⚠️ 以下字段中仅前 6 个（pe_ttm/pb/ps_ttm/pcf_ttm/mc/cmc）被代码实际请求，其余为 API 可提供但代码未请求的扩展字段。

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 数据日期 |
| `pe_ttm` | `pe_ratio` | float | PE-TTM |
| `d_pe_ttm` | `pe_ratio_deducted` | float | PE-TTM（扣非） |
| `pb` | `pb_ratio` | float | PB |
| `pb_wo_gw` | `pb_ratio_ex_goodwill` | float | PB（不含商誉） |
| `ps_ttm` | `ps_ratio` | float | PS-TTM |
| `pcf_ttm` | `pcf_ratio` | float | PCF-TTM |
| `dyr` | `dividend_yield` | float | 股息率（小数，0.03 = 3%） |
| `ey` | `earnings_yield` | float | 公司收益率（小数） |
| `ev_ebit_r` | `ev_ebit` | float | EV/EBIT |
| `ev_ebitda_r` | `ev_ebitda` | float | EV/EBITDA |
| `sp` | `price` | float | 股价 |
| `spc` | `change_pct` | float | 涨跌幅（小数） |
| `spa` | `amplitude` | float | 股价振幅（小数） |
| `tv` | `volume` | float | 成交量（股） |
| `ta` | `amount` | float | 成交金额（元） |
| `to_r` | `turnover_rate` | float | 换手率（小数） |
| `mc` | `market_cap` | float | 总市值（元） |
| `mc_om` | `market_cap_a` | float | A股市值（元） |
| `cmc` | `circulating_market_cap` | float | 流通市值（元） |
| `ecmc` | `free_float_market_cap` | float | 自由流通市值（元） |
| `ecmc_psh` | `free_float_market_cap_per_sh` | float | 人均自由流通市值（元） |
| `shn` | `shareholder_count` | int | 总股东人数 |

### 融资融券指标（同日频）

> ⚠️ 代码未请求这些字段（get_valuation 仅请求 pe_ttm/pb/ps_ttm/pcf_ttm/mc/cmc）

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `fpa` | `margin_buy_amount` | float | 融资买入金额（元） |
| `fra` | `margin_repay_amount` | float | 融资偿还金额（元） |
| `fnpa` | `margin_net_buy_amount` | float | 融资净买入金额（元） |
| `fb` | `margin_balance` | float | 融资余额（元） |
| `ssa` | `short_sell_amount` | float | 融券卖出金额（元） |
| `sra` | `short_repay_amount` | float | 融券偿还金额（元） |
| `snsa` | `short_net_sell_amount` | float | 融券净卖出金额（元） |
| `sb` | `short_balance` | float | 融券余额（元） |

### 陆股通指标（同日频）

> ⚠️ 代码未请求这些字段

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `ha_sh` | `northbound_shares` | float | 陆股通持仓股数 |
| `ha_shm` | `northbound_amount` | float | 陆股通持仓金额（元） |
| `mm_nba` | `northbound_net_buy` | float | 陆股通净买入金额（元） |

### 财务指标（`get_finance_indicators` 使用）

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `roe` | `roe` | float | ROE（小数，0.15 = 15%） |
| `roa` | `roa` | float | ROA（小数） |
| `gross_profit_margin` | `gross_profit_margin` | float | 毛利率（小数） |
| `net_profit_margin` | `net_profit_margin` | float | 净利率（小数） |
| `debt_to_asset` | `debt_to_asset` | float | 资产负债率（小数） |
| `current_ratio` | `current_ratio` | float | 流动比率 |
| `quick_ratio` | `quick_ratio` | float | 速动比率 |
| `asset_turnover` | `asset_turnover` | float | 总资产周转率 |
| `inventory_turnover` | `inventory_turnover` | float | 存货周转率 |
| `receivables_turnover` | `receivables_turnover` | float | 应收账款周转率 |

### 估值统计指标（metricsList 命名规则）

格式：`{metricsName}.{granularity}.{statisticsDataType}`

只支持 6 个 metricsName：

| metricsName | 对应标准字段前缀 |
|-------------|----------------|
| `pe_ttm` | `pe_ttm_` |
| `d_pe_ttm` | `d_pe_ttm_` |
| `pb` | `pb_` |
| `pb_wo_gw` | `pb_wo_gw_` |
| `ps_ttm` | `ps_ttm_` |
| `dyr` | `dyr_` |

granularity 取值：

| 值 | 含义 |
|----|------|
| `fs` | 上市以来 |
| `y20` | 20年 |
| `y10` | 10年 |
| `y5` | 5年 |
| `y3` | 3年 |
| `y1` | 1年 |

statisticsDataType 取值：

| 值 | 含义 |
|----|------|
| `cvpos` | 分位点%（0~1 小数） |
| `q2v` | 20%分位点值 |
| `q5v` | 50%分位点值（中位数） |
| `q8v` | 80%分位点值 |
| `minv` | 最小值 |
| `maxv` | 最大值 |
| `maxpv` | 最大正值 |
| `avgv` | 平均值 |

> 示例：`pe_ttm.y3.cvpos` → 当处理杏仁 API 返回此列时，标准列名为 `pe_ttm_y3_cvpos`。

---

## `cn/company/fs/non_financial` — 财务报表

**对应方法**：`get_financial`

**请求格式**：`metricsList` 中每项为 `{granularity}.{tableName}.{fieldName}.{expressionCalculateType}`

### 通用返回字段

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 财报日期（指数） |
| `reportDate` | `report_date` | Date | 公告日期 |
| `standardDate` | `standard_date` | Date | 标准财年日期 |
| `stockCode` | `symbol` | str | 股票代码 |
| `reportType` | `report_type` | str | 财报类型 |
| `currency` | — | str | 货币（忽略） |
| `auditOpinionType` | `audit_opinion` | str | 审计意见 |

### 利润表指标（`ps.*`，共 91 个）

| # | 理杏仁 raw fieldName | 中文名称 | 标准字段 |
|---|---------------------|----------|----------|
| 1 | `ps.toi` | 营业总收入 | `total_revenue` |
| 2 | `ps.oi` | 营业收入 | `operating_revenue` |
| 3 | `ps.ii` | 利息收入 | `interest_income` |
| 4 | `ps.ep` | 已赚保费 | `earned_premium` |
| 5 | `ps.faci` | 手续费及佣金收入 | `fee_commission_income` |
| 6 | `ps.ooi` | 其他业务收入 | `other_operating_income` |
| 7 | `ps.toc` | 营业总成本 | `total_operating_cost` |
| 8 | `ps.oc` | 营业成本 | `operating_cost` |
| 9 | `ps.gp_m` | 毛利率 | `gross_profit_margin` |
| 10 | `ps.ie` | 利息支出 | `interest_expense` |
| 11 | `ps.face` | 手续费及佣金支出 | `fee_commission_expense` |
| 12 | `ps.s` | 退保金 | `surrender_value` |
| 13 | `ps.ce` | 保险合同赔付支出 | `insurance_claim_expense` |
| 14 | `ps.iiicr` | 提取保险责任准备金净额 | `insurance_reserve_net` |
| 15 | `ps.phdrfpip` | 保单红利支出 | `policy_dividend_expense` |
| 16 | `ps.rie` | 分保费用 | `reinsurance_expense` |
| 17 | `ps.tas` | 税金及附加 | `tax_surcharge` |
| 18 | `ps.se` | 销售费用 | `selling_expense` |
| 19 | `ps.ae` | 管理费用 | `admin_expense` |
| 20 | `ps.rade` | 研发费用 | `research_expense` |
| 21 | `ps.crade` | 资本化研发支出 | `capitalized_research` |
| 22 | `ps.crade_r` | 资本化研发支出占比 | `capitalized_research_ratio` |
| 23 | `ps.fe` | 财务费用 | `financial_expense` |
| 24 | `ps.ieife` | (其中)利息费用 | `interest_expense_of_fe` |
| 25 | `ps.iiife` | (其中)利息收入 | `interest_income_of_fe` |
| 26 | `ps.se_r` | 销售费用率 | `selling_expense_ratio` |
| 27 | `ps.ae_r` | 管理费用率 | `admin_expense_ratio` |
| 28 | `ps.rade_r` | 研发费用率 | `research_expense_ratio` |
| 29 | `ps.fe_r` | 财务费用率 | `financial_expense_ratio` |
| 30 | `ps.oe_r` | 营业费用率 | `operating_expense_ratio` |
| 31 | `ps.foe_r` | 四项费用率 | `four_expense_ratio` |
| 32 | `ps.oic` | 其他收益 | `other_income` |
| 33 | `ps.ivi` | 投资收益 | `investment_income` |
| 34 | `ps.iifaajv` | 对联营/合营企业投资收益 | `inv_income_associate_jv` |
| 35 | `ps.iftdofamaac` | 终止确认金融资产投资收益 | `inv_income_fin_asset_derec` |
| 36 | `ps.ei` | 汇兑收益 | `exchange_income` |
| 37 | `ps.nehb` | 净敞口套期收益 | `net_exposure_hedge` |
| 38 | `ps.ciofv` | 公允价值变动收益 | `fair_value_change_income` |
| 39 | `ps.cilor` | 信用减值损失 | `credit_impairment_loss` |
| 40 | `ps.ailor` | 资产减值损失 | `asset_impairment_loss` |
| 41 | `ps.oail` | 其他资产减值损失 | `other_asset_impairment_loss` |
| 42 | `ps.adi` | 资产处置收益 | `asset_disposal_income` |
| 43 | `ps.ooe` | 其他业务成本 | `other_operating_expense` |
| 44 | `ps.cp` | 核心利润 | `core_profit` |
| 45 | `ps.cp_r` | 核心利润率 | `core_profit_ratio` |
| 46 | `ps.op` | 营业利润 | `operating_profit` |
| 47 | `ps.op_s_r` | 营业利润率 | `operating_profit_ratio` |
| 48 | `ps.op_op_r` | 其他营业利润率 | `other_operating_profit_ratio` |
| 49 | `ps.noi` | 营业外收入 | `non_operating_income` |
| 50 | `ps.ncadarg` | 非流动资产毁损报废利得 | `non_current_asset_gain` |
| 51 | `ps.noe` | 营业外支出 | `non_operating_expense` |
| 52 | `ps.ncadarl` | 非流动资产毁损报废损失 | `non_current_asset_loss` |
| 53 | `ps.tp` | 利润总额 | `total_profit` |
| 54 | `ps.rade_tp_r` | 研发费占利润总额比值 | `research_to_profit_ratio` |
| 55 | `ps.ebit` | 息税前净利润(EBIT) | `ebit` |
| 56 | `ps.ebitda` | 息税折旧摊销前盈利(EBITDA) | `ebitda` |
| 57 | `ps.ite` | 所得税费用 | `income_tax_expense` |
| 58 | `ps.ite_tp_r` | 有效税率 | `effective_tax_rate` |
| 59 | `ps.np` | 净利润 | `net_profit` |
| 60 | `ps.np_s_r` | 净利润率 | `net_profit_ratio` |
| 61 | `ps.npfco` | 持续经营净利润 | `net_profit_continuing` |
| 62 | `ps.npfdco` | 终止经营净利润 | `net_profit_discontinued` |
| 63 | `ps.npatshaoehopc` | 归母及其他权益持有者净利润 | `net_profit_parent_other` |
| 64 | `ps.npatoshopc` | 归母普通股股东净利润 | `net_profit_parent` |
| 65 | `ps.npatmsh` | 少数股东损益 | `net_profit_minority` |
| 66 | `ps.npadnrpatoshaopc` | 扣非归母净利润 | `net_profit_parent_deducted` |
| 67 | `ps.npadnrpatoshaopc_npatoshopc_r` | 扣非净利润占比 | `deducted_profit_ratio` |
| 68 | `ps.wroe` | 加权ROE | `weighted_roe` |
| 69 | `ps.wdroe` | 扣非加权ROE | `weighted_roe_deducted` |
| 70 | `ps.beps` | 基本每股收益 | `basic_eps` |
| 71 | `ps.deps` | 稀释每股收益 | `diluted_eps` |
| 72 | `ps.tci` | 综合收益总额 | `total_comprehensive_income` |
| 73 | `ps.tciatshaoehopc` | 归母综合收益 | `comprehensive_income_parent` |
| 74 | `ps.tciatoshopc` | 归母普通股综合收益 | `comprehensive_income_parent_ord` |
| 75 | `ps.tciatmsh` | 少数股东综合收益 | `comprehensive_income_minority` |
| 76 | `ps.natooci` | 其他综合收益税后净额 | `other_comprehensive_income_net` |
| 77 | `ps.d_oi` | 境内收入 | `domestic_revenue` |
| 78 | `ps.d_oc` | 境内营业成本 | `domestic_cost` |
| 79 | `ps.d_oi_r` | 境内收入占比 | `domestic_revenue_ratio` |
| 80 | `ps.d_gp_m` | 境内毛利率 | `domestic_gross_margin` |
| 81 | `ps.o_oi` | 海外收入 | `overseas_revenue` |
| 82 | `ps.o_oc` | 海外营业成本 | `overseas_cost` |
| 83 | `ps.o_oi_r` | 海外收入占比 | `overseas_revenue_ratio` |
| 84 | `ps.o_gp_m` | 海外毛利率 | `overseas_gross_margin` |
| 85 | `ps.da` | 分红金额 | `dividend_amount` |
| 86 | `ps.d_np_r` | 分红率 | `dividend_payout_ratio` |
| 87 | `ps.da_om` | A股分红金额 | `dividend_amount_a` |
| 88 | `ps.fa_om` | A股融资金额 | `financing_amount_a` |
| 89 | `ps.spc_a` | 年度涨跌幅 | `price_change_annual` |
| 90 | `ps.tfci_r` | 前五大客户收入占比 | `top5_customer_ratio` |
| 91 | `ps.tfsp_r` | 前五大供应商采购占比 | `top5_supplier_ratio` |

> **Note**: 理杏仁文档中 `bs.*`（资产负债表）和 `cf.*`（现金流量表）的字段名未在 API 文档中枚举。
> 当前 `get_goodwill_data` 中已知使用的有：
> - `bs.g` → `goodwill`（商誉）
> - `bs.ta` → `total_assets`（总资产）
> - `bs.tl` → `total_liabilities`（总负债）
> 
> 其余 bs/cf 字段需从理杏仁网站实际交互中确认后补全。

### expressionCalculateType 速查

```
粒度  y(年报)    hy(半年报)  q(季报)
─────────────────────────────────────
bs    t,t_r,    t,t_r,     t,t_r,
      t_y2y,    t_y2y,     t_y2y,
      t_c2c     t_c2c,     t_c2c,
                c,c_r,     c,c_r,
                c_y2y,     c_y2y,
                c_c2c      c_c2c
─────────────────────────────────────
ps    t,t_r,    t,t_r,     t,t_r,
      t_y2y     t_y2y,     t_y2y,
                t_c2c,     t_c2c,
                c,c_r,     c,c_r,
                c_y2y,     c_y2y,
                c_c2c,     c_c2c,
                c_2y,      c_2y,
                ttm,       ttm,
                ttm_y2y,   ttm_y2y,
                ttm_c2c    ttm_c2c
─────────────────────────────────────
cf    t,t_r,    t,t_r,     t,t_r,
      t_y2y     t_y2y,     t_y2y,
                t_c2c,     t_c2c,
                c,c_r,     c,c_r,
                c_y2y,     c_y2y,
                c_c2c,     c_c2c,
                c_2y,      c_2y,
                ttm,       ttm,
                ttm_y2y,   ttm_y2y,
                ttm_c2c    ttm_c2c
```

---

## `cn/company/dividend` — 分红

**对应方法**：`get_dividend`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 公告日期（指数） |
| `content` | `content` | str | 分红方案文字描述 |
| `bonusSharesFromProfit` | `stock_dividend` | float | 送股（每股送股数） |
| `bonusSharesFromCapitalReserve` | `stock_split` | float | 转增（每股转增数） |
| `dividend` | `cash_dividend` | float | 现金分红（每股，元） |
| `currency` | `currency` | str | 货币 |
| `dividendAmount` | `dividend_total_amount` | float | 分红总金额（元） |
| `annualNetProfit` | `annual_net_profit` | float | 年度净利润（元） |
| `annualNetProfitDividendRatio` | `dividend_payout_ratio` | float | 年度净利润分红比例（小数） |
| `registerDate` | `register_date` | Date | 股权登记日 |
| `exDate` | `ex_date` | Date | 除权除息日 |
| `paymentDate` | `payment_date` | Date | 分红到账日 |
| `fsEndDate` | `fs_end_date` | Date | 财报时间 |

---

## `cn/company/margin-trading-and-securities-lending` — 融资融券（日频明细）

**对应方法**：`get_margin_trading`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 日期（指数） |
| `financingPurchaseAmount` | `margin_buy` | float | 融资买入金额（元） |
| `financingRepaymentAmount` | `margin_repay` | float | 融资偿还金额（元） |
| `financingBalance` | `margin_balance` | float | 融资余额（元） |
| `securitiesSellVolume` | `short_sell_volume` | float | 融券卖出量（股） |
| `securitiesRepaymentVolume` | `short_repay_volume` | float | 融券偿还量（股） |
| `securitiesSellAmount` | `short_sell_amount` | float | 融券卖出金额（元） |
| `securitiesRepaymentAmount` | `short_repay_amount` | float | 融券偿还金额（元） |
| `securitiesBalance` | `short_balance` | float | 融券余额（元） |
| `securitiesMargin` | `short_margin` | float | 融券余量（股） |
| `financingSecuritiesBalance` | `margin_securities_balance` | float | 融资融券余额（元） |

---

## `cn/company/shareholders-num` — 股东人数

**对应方法**：`get_shareholder_data`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 数据日期（指数） |
| `total` | `shareholder_count` | int | 股东总人数 |
| `shareholdersNumberChangeRate` | `shareholder_change_pct` | float | 股东人数变化比例（小数，0.05 = +5%） |
| `spc` | — | float | 同期股价涨跌幅（可选） |

---

## `cn/company/trading-abnormal` — 龙虎榜

**对应方法**：`get_dragon_tiger_list`, `get_dragon_tiger_summary`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 日期（指数） |
| `stockCode` | `symbol` | str | 股票代码 |
| `reasonForDisclosure` | `reason` | str | 上榜原因 |
| `institutionBuyCount` | `institution_buy_count` | int | 机构买入家数 |
| `institutionSellCount` | `institution_sell_count` | int | 机构卖出家数 |
| `institutionBuyAmount` | `institution_buy_amount` | float | 机构买入金额（元） |
| `institutionSellAmount` | `institution_sell_amount` | float | 机构卖出金额（元） |
| `institutionNetPurchaseAmount` | `inst_net_buy_amount` | float | 机构净买入金额（元） |
| `totalPurchaseAmount` | `total_buy_amount` | float | 总买入金额（元） |
| `totalSellAmount` | `total_sell_amount` | float | 总卖出金额（元） |
| `totalNetPurchaseAmount` | `total_net_purchase_amount` | float | 总净买入金额（元） |

> `buyList` 和 `sellList` 数组字段在 `get_dragon_tiger_list`/`summary` 中不展开，仅返回汇总字段。

---

## `cn/company/block-deal` — 大宗交易

**对应方法**：`get_block_deal`, `get_block_deal_summary`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 交易日期（指数） |
| `stockCode` | `symbol` | str | 股票代码 |
| `tradingPrice` | `price` | float | 成交价（元） |
| `tradingAmount` | `amount` | float | 成交金额（元） |
| `tradingVolume` | `volume` | float | 成交量（股） |
| `buyBranch` | `buy_branch` | str | 买方营业部 |
| `sellBranch` | `sell_branch` | str | 卖方营业部 |
| `discountRate` | `discount_rate` | float | 折价率（小数，-0.05 = 折价5%，0.03 = 溢价3%） |

---

## `cn/company/pledge` — 股权质押

**对应方法**：`get_equity_pledge`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `announce_date` | Date | 公告日期 |
| `pledgor` | `pledgor` | str | 出质人 |
| `pledgee` | `pledgee` | str | 质权人 |
| `pledgeMatters` | `pledge_matters` | str | 质押事项 |
| `pledgeSharesNature` | `shares_nature` | str | 质押股份性质 |
| `pledgeAmount` | `pledge_shares` | float | 质押数量（股） |
| `pledgePercentageOfTotalEquity` | `pledge_ratio` | float | 占总股本比例（小数） |
| `pledgeStartDate` | `pledge_start_date` | Date | 质押起始日 |
| `pledgeEndDate` | `pledge_end_date` | Date | 质押终止日 |
| `pledgeDischargeDate` | `discharge_date` | Date | 质押解除日 |
| `pledgeDischargeExplanation` | `discharge_explanation` | str | 质押解除说明 |
| `pledgeDischargeAmount` | `discharge_shares` | float | 质押解除数量（股） |
| `isPledgeRepurchaseTransactions` | `is_repurchase` | bool | 是否质押式回购 |
| `accumulatedPledgePercentageOfTotalEquity` | `total_pledge_ratio` | float | 累计质押占总股本比例（小数） |

---

## `cn/company/equity-change` — 股本变动

**对应方法**：`get_restricted_release`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `release_date` | Date | 变动日期 |
| `stockCode` | `symbol` | str | 股票代码 |
| `declarationDate` | `declaration_date` | Date | 公告日期 |
| `changeReason` | `change_reason` | str | 变动原因 |
| `capitalization` | `release_shares` | float | 总股本变动数量 |
| `outstandingSharesAChangeRatio` | `release_ratio` | float | 流通A股变动比例（小数） |

---

## `cn/company/announcement` — 公告

**对应方法**：`get_repurchase_data`, `get_performance_forecast`, `get_performance_express`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 公告日期（指数） |
| `linkText` | `title` | str | 公告标题 |
| `linkUrl` | `url` | str | 公告链接 |
| `linkType` | `link_type` | str | 链接类型 |
| `types` | `announcement_types` | list[str] | 公告分类标签 |

---

## `cn/company/industries` — 股票所属行业

**对应方法**：`get_industry_classification`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `name` | `industry_name` | str | 行业名称 |
| `areaCode` | `area_code` | str | 地区代码 |
| `stockCode` | `industry_code` | str | 行业代码 |
| `source` | `source` | str | 行业来源（`sw` / `sw_2021` / `cni`） |

---

## `cn/company/profile` — 公司概况

**对应方法**：`get_stock_info`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `stockCode` | `symbol` | str | 股票代码 |
| `companyName` | `name` | str | 公司名称 |
| `historyStockNames` | `history_names` | list | 历史曾用名 |
| `province` | `province` | str | 省份 |
| `city` | `city` | str | 城市 |
| `actualControllerTypes` | `controller_types` | list[str] | 实际控制人类型 |
| `actualControllerName` | `controller_name` | str | 实际控制人名称 |

---

# 指数 API

## `cn/index/candlestick` — 指数 K 线

**对应方法**：`get_index_daily`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 交易日（指数） |
| `open` | `open` | float | 开盘点位 |
| `high` | `high` | float | 最高点位 |
| `low` | `low` | float | 最低点位 |
| `close` | `close` | float | 收盘点位 |
| `volume` | `volume` | float | 成交量 |
| `amount` | `amount` | float | 成交额 |
| `change` | `change_pct` | float | 涨跌幅（小数） |

---

## `cn/index/fundamental` — 指数基本面

**对应方法**：`get_index_valuation`

**请求参数**： `metricsList` 支持三种格式：
1. `{metricsName}.{granularity}.{metricsType}.{statisticsDataType}` — 估值指标（pe_ttm/pb/ps_ttm/dyr）
2. `{metricsName}.{metricsType}` — 简化格式
3. `{metricsName}` — 独立指标

### 估值指标

> ⚠️ 代码仅请求 `pe_ttm.mcw` 和 `pb.mcw` 两个指标，其余为 API 可提供但代码未请求的扩展字段。

| 理杏仁 metricsName | 标准字段 | 说明 |
|--------------------|----------|------|
| `pe_ttm` | `pe` | PE-TTM |
| `pb` | `pb` | PB |
| `ps_ttm` | `ps_ratio` | PS-TTM |
| `dyr` | `dividend_yield` | 股息率 |

**metricsType（权重方式）**：

| 值 | 含义 |
|----|------|
| `mcw` | 市值加权 |
| `ew` | 等权 |
| `ewpvo` | 正数等权 |
| `avg` | 平均值 |
| `median` | 中位数 |

**granularity / statisticsDataType 同 `fundamental/non_financial` 的估值统计指标（见上方）。**

### 独立指标

| 理杏仁 metricsName | 标准字段 | 类型 | 说明 |
|--------------------|----------|------|------|
| `cp` | `close` | float | 收盘点位 |
| `cpc` | `change_pct` | float | 涨跌幅（小数） |
| `cpa` | `amplitude` | float | 点位振幅（小数） |
| `r_cp` | `total_return_close` | float | 全收益收盘点位 |
| `r_cpc` | `total_return_change_pct` | float | 全收益涨跌幅（小数） |
| `tv` | `volume` | float | 成交量 |
| `ta` | `amount` | float | 成交额（元） |
| `to_r` | `turnover_rate` | float | 换手率（小数） |
| `mc` | `market_cap` | float | 总市值（元） |
| `mc_om` | `market_cap_a` | float | A股市值（元） |
| `cmc` | `circulating_market_cap` | float | 流通市值（元） |
| `ecmc` | `free_float_market_cap` | float | 自由流通市值（元） |
| `fpa` | `margin_buy_amount` | float | 融资买入金额（元） |
| `fra` | `margin_repay_amount` | float | 融资偿还金额（元） |
| `fnpa` | `margin_net_buy_amount` | float | 融资净买入金额（元） |
| `fb` | `margin_balance` | float | 融资余额（元） |
| `ssa` | `short_sell_amount` | float | 融券卖出金额（元） |
| `sra` | `short_repay_amount` | float | 融券偿还金额（元） |
| `snsa` | `short_net_sell_amount` | float | 融券净卖出金额（元） |
| `sb` | `short_balance` | float | 融券余额（元） |
| `ha_shm` | `northbound_amount` | float | 陆股通持仓金额（元） |
| `mm_nba` | `northbound_net_buy` | float | 陆股通净买入金额（元） |
| `fet_as_ma` | `fund_etf_asset_scale` | float | A股场内基金资产规模（元） |
| `fet_snif_ma` | `fund_etf_net_inflow` | float | A股场内基金认购净流入（元） |
| `launchDate` | `launch_date` | Date | 指数发布时间 |

---

## `cn/index/constituents` — 指数成分股

**对应方法**：`get_concept_constituents`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `stockCode` | `symbol` | str | 成分股代码 |
| `areaCode` | `area_code` | str | 地区代码 |
| `market` | `market` | str | 市场 |

---

## `cn/index/mutual-market` — 互联互通（北向资金）

**对应方法**：`get_north_money`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 日期（指数） |
| `shareholdingsMoney` | `net_inflow` | float | 港资持股金额（元） |
| `shareholdingsMoneyToMarketCap` | `hold_ratio` | float | 港资持股占市值比例（小数） |

---

# 基金/ETF API

## `cn/fund` — 基金列表

**对应方法**：`get_etf_list`, `get_lof_list`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `stockCode` | `symbol` | str | 基金代码 |
| `name` | `name` | str | 基金名称 |
| `shortName` | `short_name` | str | 简称 |
| `fundSecondLevel` | `fund_type` | str | 基金二级分类 |
| `exchange` | `exchange` | str | 交易所 |
| `inceptionDate` | `inception_date` | Date | 合同生效日 |

---

## `cn/fund/candlestick` — 基金 K 线（ETF 行情）

**对应方法**：`get_etf_hist`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 交易日（指数） |
| `open` | `open` | float | 开盘价 |
| `high` | `high` | float | 最高价 |
| `low` | `low` | float | 最低价 |
| `close` | `close` | float | 收盘价 |
| `volume` | `volume` | float | 成交量 |
| `amount` | `amount` | float | 成交额 |
| `change` | `change_pct` | float | 涨跌幅（小数） |
| `complexFactor` | — | float | 复权因子（内部使用） |

---

## `cn/fund/net-value` — 基金净值

**对应方法**：`get_fund_nav`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 净值日期（指数） |
| `netValue` | `nav` | float | 单位净值 |

---

## `cn/fund/shareholdings` — 基金持仓

**对应方法**：`get_fund_portfolio`

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `date` | `date` | Date | 财报日期（指数） |
| `stockCode` | `stock_code` | str | 持仓股票代码 |
| `stockAreaCode` | `stock_area` | str | 股票地区代码 |
| `holdings` | `holdings` | float | 持股数量（股） |
| `marketCap` | `market_cap` | float | 持仓市值（元） |
| `netValueRatio` | `ratio` | float | 持仓占净值比例（小数） |

---

# 港股 API

## `hk/index/hot/mm_ah` — AH 溢价/互联互通

**对应方法**：`get_ah_premium`

> ⚠️ 代码仅重命名前 3 个字段（symbol/date/change_pct），其余 mm_* 字段保持原始 API 名称。

| 理杏仁字段 | 标准字段 | 类型 | 说明 |
|------------|----------|------|------|
| `stockCode` | `symbol` | str | 股票代码 |
| `last_data_date` | `date` | Date | 数据日期（指数） |
| `cpc` | `change_pct` | float | 涨跌幅（小数） |
| `mm_sha` | `northbound_hold_amount` | float | 陆股通持仓金额（元） |
| `mm_sha_mc_r` | `northbound_hold_mcap_ratio` | float | 持仓占市值比例（小数） |
| `mm_sh_nba_d1` | `northbound_net_buy_1d` | float | 近1日净买入（元） |
| `mm_sh_nba_d5` | `northbound_net_buy_5d` | float | 近5日净买入（元） |
| `mm_sh_nba_d20` | `northbound_net_buy_20d` | float | 近20日净买入（元） |
| `mm_sh_nba_d60` | `northbound_net_buy_60d` | float | 近60日净买入（元） |
| `mm_sh_nba_d120` | `northbound_net_buy_120d` | float | 近120日净买入（元） |
| `mm_sh_nba_d240` | `northbound_net_buy_240d` | float | 近240日净买入（元） |
| `mm_sh_nba_ys` | `northbound_net_buy_ytd` | float | 年初至今净买入（元） |

---

# 宏观 API

## `macro/interest-rates` — 利率

**对应方法**：`get_bond_yield`, `get_shibor_rate`

### 国债/存款/贷款利率

| 理杏仁 raw metricName | 标准字段 | 说明 |
|-----------------------|----------|------|
| `rmb_bdirofi_d` | `deposit_rate` | 存款基准利率 |
| `rmb_bdirofi_y1` | `deposit_1y` | 1年期存款利率 |
| `rmb_bdirofi_y3` | `deposit_3y` | 3年期存款利率 |
| `rmb_bdirofi_y5` | `deposit_5y` | 5年期存款利率 |
| `rmb_bdirofi_y10` | `deposit_10y` | 10年期国债收益率 |
| `rmb_blrofi_wy1` | `loan_1y` | 1年期贷款利率 |
| `rmb_blrofi_mty5` | `loan_over_5y` | 5年以上贷款利率 |
| `lpr_y1` | `lpr_1y` | 1年期 LPR |
| `lpr_y5` | `lpr_5y` | 5年期 LPR |

### Shibor

| 理杏仁 raw metricName | 标准字段 | 说明 |
|-----------------------|----------|------|
| `shibor_on` | `shibor_on` | 隔夜 Shibor |
| `shibor_w1` | `shibor_1w` | 1周 Shibor |
| `shibor_w2` | `shibor_2w` | 2周 Shibor |
| `shibor_m1` | `shibor_1m` | 1月 Shibor |
| `shibor_m3` | `shibor_3m` | 3月 Shibor |
| `shibor_m6` | `shibor_6m` | 6月 Shibor |
| `shibor_m9` | `shibor_9m` | 9月 Shibor |
| `shibor_y1` | `shibor_1y` | 1年 Shibor |

---

## `macro/price-index` — 价格指数

**对应方法**：`get_cpi_data`, `get_ppi_data`, `get_pmi_index`

| 理杏仁 raw metricName (关键词匹配) | 标准字段 | 说明 |
|-----------------------------------|----------|------|
| 含 `cpi`（大小写不敏感） | `cpi` | CPI |
| 含 `ppi`（大小写不敏感） | `ppi` | PPI |
| 含 `mi_pmi` | `manufacturing_pmi` | 制造业 PMI |
| 含 `n_mi_pmi` | `non_manufacturing_pmi` | 非制造业 PMI |
| 含 `c_pmi` | `composite_pmi` | 综合 PMI |

> **Note**：理杏仁 `macro/price-index` 返回的列名是动态的（根据请求的 metricsList），上述为标准字段映射规则。

---

## `macro/money-supply` — 货币供应量

**对应方法**：`get_m2_supply`

| 理杏仁 raw metricName (关键词匹配) | 标准字段 | 说明 |
|-----------------------------------|----------|------|
| 含 `m2`（大小写不敏感） | `m2` | M2 货币供应量 |

---

## `macro/gdp` — GDP

**对应方法**：`get_gdp`

| 理杏仁 raw metricName (关键词匹配) | 标准字段 | 说明 |
|-----------------------------------|----------|------|
| 含 `gdp`（大小写不敏感） | `gdp` | GDP |

---

## `macro/gold-price` — 黄金价格

**对应方法**：`get_gold_price`

| 理杏仁 raw metricName (关键词匹配) | 标准字段 | 说明 |
|-----------------------------------|----------|------|
| 含 `sge_pm_cny` | `gold_price_cny` | 上海金交所黄金价格（元/克） |

---

## `macro/crude-oil` — 原油

**对应方法**：`get_crude_oil`

| 理杏仁 raw metricName (关键词匹配) | 标准字段 | 说明 |
|-----------------------------------|----------|------|
| 含 `wti_co_sp` | `wti_crude_oil` | WTI 原油价格（美元/桶） |
| 含 `brent_co_sp` | `brent_crude_oil` | 布伦特原油价格（美元/桶） |

---

## `macro/social-financing` — 社会融资规模

**对应方法**：`get_social_financing`

| 理杏仁 raw metricName | 标准字段 | 说明 |
|-----------------------|----------|------|
| `m.sf.t` | `total_social_financing` | 社会融资规模 |
| `m.sf_rmbl.t` | `rmb_loan` | 人民币贷款 |
| `m.sf_fl.t` | `foreign_currency_loan` | 外币贷款（折合人民币） |
| `m.sf_el.t` | `entrust_loan` | 委托贷款 |
| `m.sf_tl.t` | `trust_loan` | 信托贷款 |
| `m.sf_ubc.t` | `unaccepted_bill` | 未贴现银行承兑汇票 |
| `m.sf_nf_cb.t` | `corporate_bond` | 企业债券 |
| `m.sf_gb.t` | `government_bond` | 政府债券 |
| `m.sf_nfef_dsm.t` | `equity_financing` | 非金融企业境内股票融资 |

---

## `macro/foreign-trade` — 对外贸易

**对应方法**：`get_foreign_trade`

| 理杏仁 raw metricName | 标准字段 | 说明 |
|-----------------------|----------|------|
| `m.tiae_rmb.t` | `total_trade_rmb` | 进出口总额（人民币） |
| `m.te_rmb.t` | `export_rmb` | 出口总额（人民币） |
| `m.ti_rmb.t` | `import_rmb` | 进口总额（人民币） |
| `m.tiae_usd.t` | `total_trade_usd` | 进出口总额（美元） |
| `m.te_usd.t` | `export_usd` | 出口总额（美元） |
| `m.ti_usd.t` | `import_usd` | 进口总额（美元） |

---

## `macro/currency-exchange-rate` — 汇率

**对应方法**：`get_currency_exchange_rate`

| 理杏仁 raw metricName (关键词匹配) | 标准字段 | 说明 |
|-----------------------------------|----------|------|
| 含 `usdToCny` 或 `usd_cny` | `usd_cny` | 美元兑人民币汇率 |

---

# 附录 A：`abstract_data_source` 标准字段一览

```python
# ── 行情 K 线 ──
"date", "open", "high", "low", "close", "volume", "amount", "change_pct", "turnover_rate"

# ── 估值 ──
"pe_ratio", "pb_ratio", "ps_ratio", "pcf_ratio",
"market_cap", "circulating_market_cap", "free_float_market_cap"

# ── 财务 ──
"roe", "roa", "gross_profit_margin", "net_profit_margin", "debt_to_asset",
"current_ratio", "quick_ratio", "asset_turnover", "inventory_turnover", "receivables_turnover",
"basic_eps", "diluted_eps", "ebit", "ebitda", "net_profit", "net_profit_parent",
"operating_revenue", "total_revenue", "total_profit", "operating_profit",
"total_assets", "total_liabilities", "goodwill"

# ── 分红 ──
"cash_dividend", "stock_dividend", "stock_split", "ex_date", "register_date"

# ── 融资融券 ──
"margin_balance", "margin_buy_amount", "short_balance", "short_sell_amount"

# ── 股东 ──
"shareholder_count"

# ── 大宗交易 ──
"price", "volume", "amount", "discount_rate", "buy_branch", "sell_branch"

# ── 股权质押 ──
"pledgor", "pledgee", "pledge_ratio", "pledge_shares"

# ── 龙虎榜 ──
"inst_buy_amount", "inst_sell_amount", "total_buy_amount", "total_sell_amount"

# ── 北向资金 ──
"northbound_amount", "northbound_net_buy", "northbound_hold_ratio"

# ── 宏观 ──
"cpi", "ppi", "manufacturing_pmi", "non_manufacturing_pmi", "m2", "gdp",
"gold_price_cny", "wti_crude_oil", "brent_crude_oil",
"usd_cny", "shibor_on", "shibor_1y", "lpr_1y", "lpr_5y",
"total_social_financing", "export_rmb", "import_rmb"
```

# 附录 B：编码规范（新 API 接入 Checklist）

1. 在此文档注册：理杏仁原始字段 → 标准字段
2. 在 `lixinger_adapter.py` 中创建方法，引用此文档的映射
3. 标准字段使用 `self.out.set_datetime_index(df)` 设置 DatetimeIndex
4. 标准字段使用 `self.out.to_numeric(df, cols)` 保证数值类型
5. 百分比值确认单位一致性（小数，非百分数）
6. 金额/成交量确认单位一致性（元/股，非千元/手）
