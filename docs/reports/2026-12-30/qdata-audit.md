# 跨项目数据准备与验收

> 本页保留实施前的计划或盘点结果。发布后的数据和待复核项见[本轮验收报告](qdata-delivery.md)。

把同一数据源的多项需求合在一次采集和一次检查里。[需求清单](../../../scripts/fulla_requirements.py) 记录了 14 个消费或迁移项目。各项目的基础输入去重后是 20 张表，含扩展输入共 70 张，分别走 14 张主行情、4 张财报和 52 张补充表的路径。包含存储键在内，共检查 401 个表和列的组合。其余登记表继续按原计划维护。新增需求先查列和历史范围，已有合适数据时无需新增接口。

[查看 115 张表的逐表覆盖和消费者](qdata-115.md) · [GitHub 代码和操作说明](https://github.com/yuping322/quant-data-platform/blob/af97cae/docs/consumer-demand.md)

## 范围和建议

优先补 2021 年以来的每日指标和期权历史，迁移旧库再向前延伸至 2016 年。财报、行业与股东记录保留真实可见日和修订版本。现有股东户数、前十大股东和前十大流通股东应在更新后抽核更正披露。少数样本和无事件不能等同。

本地按项目查问题时，下表中的项目使用通用配置名。其他项目沿用仓库名。

| 本地项目 | --projects 配置名 |
|---|---|
| quant-strategy-research | etf-bundle-research |
| timesfm | legacy-forecast |
| jqfactor_v2 | legacy-factors |
| strategy_v9_ensemble | legacy-ensemble |
| jk2bt-main | backtest |
| jqdata_akshare_backtrader_utility | market-diagnostics |
| stock-website-crawler | etf-pool |

| 项目 | 需求来源和优先核对项 |
|---|---|
| qsearch | `qsearch/data/provider.py` 的股票日线、复权、日历。监控从 2020 年起，指数池需要起点前一期成分 |
| factor-compute | `src/factor_compute/qdata_provider.py` 和外部依赖计划。日线之外按因子选择财报、股东、回购、分析师和资金等，财报与股东额外前取 5 年，分析师 2 年 |
| short-alpha-admission | `market_data/contracts.py`、`refresh/orchestrator.py` 与组合配置。2021 年起。盘点时 52 个启用策略中 39 个用每日指标，24 个需要申万二级历史，5 个用期权 PCR |
| market-risk-engine | `tools/fulla.py`、`tools/qdata_panel.py`。沪深 300 与中证 1000 默认 509 个交易日，至少 433 个，财报、权重与行业另取 550 天 |
| strategy-builder | qdata 接口按资产选日线，默认预热 45 个自然日 |
| etf-strategy-admission | `qdata/export/etf_bundle.py` 及消费端。ETF 行情、份额、净值和宏观，另查独立标的目录、交易日历、公司行为与可见时间 |
| quant-strategy-research | `src/qsr/bundle.py` 使用独立 ETF 包，核对标的、区间、摘要与 `known_at` |
| investment-platform | `research/real_data/akshare_backend.py` 按任务选择股票、ETF、财报、公告、转债和分钟线 |
| timesfm、jqfactor_v2 | 旧 `market.duckdb` 迁移。从 2016 年起核对股票主表、日线、流通股本、限价、停复牌与行业 |
| strategy_v9_ensemble | `code/run_daily.py` 的中证 500 历史面板、复权、行业与财务 |
| jk2bt-main | `jk2bt/data_access/data_source.py` 按资产和回测频率选择日线、分钟线、竞价等 |
| jqdata_akshare_backtrader_utility | 市场诊断的 `data/fetchers.py` 使用指数、快照、行业和北向数据 |
| stock-website-crawler | ETF 轮动的 `modules/pool_builder.py` 需要上市、退市与成交额 |

清单合并当前读取路径、可选回退和[早期登记的补采项](../../../scripts/backfill_upstream_gaps.py)。后者仅保留为扩展需求，不由此打开代理指标。清单是按已核对代码维护的输入集合，不会自动抓取其他仓库。扩展输入对选用它的策略仍可能必需。仅接收因子面板、风险结果或提供算法的项目不重复登记为原始行情消费者。AKShare 等采集库也不单列。下游固定的 qdata 版本和数据快照需分别核对。

## 本次基线与补齐顺序

参见[回补前的逐项目报告](original-20261228/qdata-project-checks.md)。下表保留首次抽样实读结果。

2026-12-29 检查的主快照为 `snap_20261229031204_8e62f83c2f`，日行情截至 12 月 28 日。115 张表都有历史记录，共 79,623,475 行。例行报告中 13 张表有冲突，业绩快报在本轮窗口内返回空集。下列列级结果来自按版本摘要核验的六个分区和一份同日估值分片，不能外推全部年份。

| 优先处理项 | 已有证据 | 处理办法 |
|---|---|---|
| 每日指标、期权 | `daily_basic` 只有 2026-11-27 至 12-28 的 22 个交易日，共 122,689 行。`option_stats` 只有 2026 年分区，共 176 行 | 先补每日指标。期权另需历史合约、日行情和标的范围，不能用近期 PCR 代填 |
| 财报 | 2026 年利润表 17,650 行中 `operating_revenue_yoy`、`net_profit_yoy`、`net_profit_cut` 全空。财务指标表 17,625 行中 `inventory_turnover` 全空，缺 `roe_waa`、`profit_dedt`、`ocf_to_profit` | 分别确认金额、同比、合并口径与披露版本。支持回补财务指标和资产负债表。利润表三个空字段仍需同口径来源 |
| 行业、股东 | 行业 17,688 行只有三次观测，缺进入日和退出日。2026 年股东户数 64,918 行中 203 行缺披露日，70 行公告日早于统计截止日。隔离副本按 12 月 29 日查询全部已知版本，读回 64,645 行 | 存储真实观测日。独立历史修订仅覆盖申万一级，二级历史仍需补。缺披露日的股东记录不能用于时点查询 |
| 回购、审计、宏观 | 回购 62,979 行，缺稳定计划标识且有同键冲突。审计意见只有 40 行。债券收益率的覆盖范围为美国国债 | 单独核实计划身份和更正，审计可走全市场回补。不得把样本未出现解释为无事件。境内国债仍缺 |
| 其他缺口 | 指数调整公告、开盘前可见的 SPY 和 VIX、分析师发布版本、龙虎榜事件标识、跨市场日历等 | 分开验证发布时间、授权范围和证券映射。生效日权重不能代替公告，采集日不能倒填为过去的可见时间 |

**单位按采集路径确认。** 12 月 28 日按股票和交易日一对一匹配的 5,575 行全部符合下表。通用 Tushare 适配器的估值换手率已转小数。下游如需要百分数，读取 `daily_basic` 后乘 100 一次，不可直接改列名，也不可用普通换手率代替自由流通换手率。

| FullA 每日指标 | 同日 FullA 兼容估值分片 | 对照 |
|---|---|---|
| `turnover_rate` 小数 | `turnover_ratio` 百分点 | 每日指标 × 100 |
| `turnover_rate_f` 小数 | 物理附加列 `turnover_rate_f` 百分点 | 每日指标 × 100 |
| `circ_mv` 万元 | `circulating_market_cap` 元 | 每日指标 × 10,000 |
| `circulating_shares` 万股 | `circulating_shares` 股 | 每日指标 × 10,000 |

## 下游仍需核实

- short-alpha-admission 的 qdata 适配器将自由流通换手率直接改为百分数列名，普通换手率回退也可能混入口径。应按来源显式换算。净流入金额列以元计，净流入量以股计。另核对开盘前 SPY、VIX、指数变更公告、龙虎榜事件身份和机构标志。
- factor-compute 还需核对 north_money 与 moneyflow_hsgt、top_shareholders 与 top10_holders、index_daily 的指数代码、AH 溢价率字段。概念和龙虎榜派生项不能仅凭列名合并。财报前取 5 年，分析师前取 2 年。
- market-risk-engine 使用独立历史修订。修订的采集时间晚于交易日期，不能证明历史可见性。ETF 两个项目还要单查 bundle 的 known_at、标的目录和摘要。
- factor-portfolio-engine 等消费加工后的数据面板，原始输入在其上游登记。AKShare、akshare-one 作为来源库单列。akshare_interface 本地只有编辑器目录。
- 本地缺失的 analysis_v2 已按 GitHub [690bce0](https://github.com/yuping322/analysis_v2/tree/690bce0ce64364accee7c86e43a958e01a75d3fc/analysis_v2/schemas/contracts) 单独做旧库字段对照。107 张源表、1,021 个字段在 qdata 中全部同名同类型，62 张与当前清单重合。另 45 张保留为旧库迁移范围。与 14 个项目的 70 张表合并后，覆盖全部 115 张登记表。这项对照没有执行旧项目，也不证明语义、主键、物理数据或日期范围相同。
- new_finstklls 的中国市场工具采集股票、宏观与龙虎榜，和上述清单有交集。美国市场还读取行情、FRED 利率、通胀、就业和 SEC EDGAR 申报及 Form 4。港股目录主要是查询说明。境外专用需求需要另行核对来源授权、时间戳、币种和标的主键，不能计入已满足的 FullA 数据。

## 定向试采文件数

股东户数和期权统计一起试采。按上述清单 1,299 个兼容分片计算，原试采选 440 个，按表试采选 23 个，减少 94.8%。文件大小和接口响应时长各不相同，减少比例不能换算成耗时节省。

## 本次验证结果

- [主提交](https://github.com/yuping322/quant-data-platform/commit/a959ef7ca4a6a9b44adb7515fbbe3205b29a3bdf) 与[日期隔离补充修复](https://github.com/yuping322/quant-data-platform/commit/af97caefdc25f89c461c1eaeae0472ac181af22b) 已推送并核对。生产例行标签、主库 CURRENT 和下游依赖没有变动。
- 5 次本地清单检查耗时中位数 0.302 秒，检测到冲突或缺年，符合预期。旧清单没有列级统计。58 项离线定向测试用时 7.98 秒，完整 470 项测试用时 47.76 秒。[GitHub CI](https://github.com/yuping322/quant-data-platform/actions/runs/52486536756) 的五个任务全部通过。
- 首次四项试采在股东户数日期检查处失败。[修复后的只读试采](https://github.com/yuping322/quant-data-platform/actions/runs/52486590727) 通过。按该清单选中 29 个分片，含自动展开的期权清单和行情、日历和参考日线。运行器约 3 分 21 秒，采集到完成验证约 59 秒，含重复构建与快照校验。没有测量同期全量工作流耗时。

| 输入 | 试采观察 | 未解决的问题 |
|---|---|---|
| 每日指标 | 返回 39,028 行，两种换手率和流通市值均非空，PB 有 38,619 行 | 仍需多年补采。按当日已有行情的 98% 作为截面检查阈值，日期另按日历核对 |
| 股东户数 | 返回 233 行，临时副本新增 213 行。2 行公告早于报告期，状态记为冲突供复核 | 只有 230 行有户数，缺户数变动和变动比例两个字段。不能把相邻报告直接相减后当作原始公告值 |
| 期权 | 清单 22,092 行，日行情 9,174 行，生成 56 个成交量 PCR 观测 | 未回补历史合约。行情收盘价有 8,908 个非空值 |
| 行业 | 5,895 行均有进入日和三级分类，当前截面的退出日为空 | 本轮没有写回生产。历史二级行业及当时可见版本仍缺 |
