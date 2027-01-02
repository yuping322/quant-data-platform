# 跨项目数据准备与验收

把同一数据源的多项需求合在一次采集和一次检查里。[需求清单](../scripts/fulla_requirements.py) 记录了 14 个消费或迁移项目。各项目的基础输入去重后是 20 张表，含扩展输入共 70 张，分别走 14 张主行情、4 张财报和 52 张补充表的路径。包含存储键在内，共检查 401 个表和列的组合。其余登记表继续按原计划维护。新增需求先查列和历史范围，已有合适数据时无需新增接口。

## 先查哪些项目受影响

在仓库根目录运行。只生成计划不需要数据、网络或密钥。

```bash
python -m scripts.fulla_demand --datasets daily_basic,money_flow
python -m scripts.fulla_demand --projects short-alpha-admission,factor-compute --required-only
python -m scripts.fulla_demand --json > /tmp/qdata-demand.json
```

JSON 的 `tables` 按表合并字段，列出基础和扩展消费者。`projects` 保留各项目自己的字段、预热期和待核实事项。`routes` 给出回放、试采和补历史的入口。`trial_with_dependencies` 包含只读父表，触发补充试采时只传 `supplement_trial` 中需要改的表。

| 项目 | 需求来源和优先核对项 |
|---|---|
| qsearch | `qsearch/data/provider.py` 的股票日线、复权、日历。监控从 2020 年起，指数池需要起点前一期成分 |
| factor-compute | `src/factor_compute/qdata_provider.py` 和外部依赖计划。日线之外按因子选择财报、股东、回购、分析师和资金等，财报与股东额外前取 5 年，分析师 2 年 |
| short-alpha-admission | `market_data/contracts.py`、`refresh/orchestrator.py` 与组合配置。2021 年起核对每日指标、申万二级历史、涨跌停、资金流和期权 PCR |
| market-risk-engine | `tools/fulla.py`、`tools/qdata_panel.py`。沪深 300 与中证 1000 默认 509 个交易日，至少 433 个，财报、权重与行业另取 550 天 |
| strategy-builder | qdata 接口按资产选日线，默认预热 45 个自然日 |
| etf-strategy-admission | `qdata/export/etf_bundle.py` 及消费端。ETF 行情、份额、净值和宏观，另查独立标的目录、交易日历、公司行为与可见时间 |
| etf-bundle-research | `src/qsr/bundle.py` 使用独立 ETF 包，核对标的、区间、摘要与 `known_at` |
| investment-platform | `research/real_data/akshare_backend.py` 按任务选择股票、ETF、财报、公告、转债和分钟线 |
| legacy-forecast、legacy-factors | 旧 `market.duckdb` 迁移。从 2016 年起核对股票主表、日线、流通股本、限价、停复牌与行业 |
| legacy-ensemble | `code/run_daily.py` 的中证 500 历史面板、复权、行业与财务 |
| backtest | `jk2bt/data_access/data_source.py` 按资产和回测频率选择日线、分钟线、竞价等 |
| market-diagnostics | 市场诊断的 `data/fetchers.py` 使用指数、快照、行业和北向数据 |
| etf-pool | ETF 轮动的 `modules/pool_builder.py` 需要上市、退市与成交额 |

清单合并当前读取路径、可选回退和[早期登记的补采项](../scripts/backfill_upstream_gaps.py)。后者仅保留为扩展需求，不由此打开代理指标。清单是按已核对代码维护的输入集合，不会自动抓取其他仓库。扩展输入对选用它的策略仍可能必需。仅接收因子面板、风险结果或提供算法的项目不重复登记为原始行情消费者。AKShare 等采集库也不单列。下游固定的 qdata 版本和数据快照需分别核对。

## 核对已经发布的版本

`QDATA_ROOT` 指向 FullA 根目录。先读取 `snapshots/CURRENT`、对应快照 JSON 和根目录 `manifest.json`。需要三者指向同一个已提交版本，逐表行数一致。

```bash
python -m scripts.fulla_demand --root "$QDATA_ROOT" --inventory
python -m scripts.fulla_demand --root "$QDATA_ROOT" --projects short-alpha-admission --datasets daily_basic,option_stats --json
```

- `--inventory` 只读清单，检查发布状态、缺年、待重试和已有的字段统计。[线上巡检](../.github/workflows/fulla-status.yml) 复用原有清单输出同一份提示，不额外下载分区。项目缺口不改变例行发布条件。
- 新版 [FullA 快照构建器](../scripts/fulla_snapshot.py) 在第一次有变更的构建中按不可变分区路径保存行数和每列非空数。优先读取 Parquet 页脚，统计缺失时只读对应列。后续只重算新版本。旧清单的 `field_evidence=unknown` 表示缺少列级证据。
- 省略 `--inventory` 时还要有选中分区的 `data.parquet`、`_COMMITTED` 和日频检查需要的交易日历。逐分区核验版本摘要、行数、缺列、全空列及披露日期缺失，再查日频表缺失的交易日。退市日和行业退出日允许全空。交易日检查按整表日期集合计算，不能证明每只证券都覆盖。事件、指数调样和财报不按每日应有记录判断。
- 命令成功且未检测到问题返回 0。输入无效或检测到问题返回 2。输出中的 `gaps` 另行核实，不计入退出码。退出码不代表策略可以上线。

## 补齐顺序与数据口径

| 输入 | 检查重点 |
|---|---|
| 每日指标、期权 | 检查最早可用日期和交易日空洞。期权统计依赖历史合约、日行情和标的范围，不能用近期 PCR 代填 |
| 财报 | 按披露版本区分同比和扣非金额。回补支持财务指标、资产负债表、利润表和现金流量表。同比与扣非金额仍需同口径来源 |
| 行业、股东 | 保存真实观测日和有效区间。独立历史修订区分申万一级与二级。缺披露日的股东记录不能用于时点查询 |
| 回购、审计、宏观 | 核实计划身份和更正、审计样本范围、国债市场及期限。不得把样本未出现解释为无事件 |
| 其他 | 指数权重生效日无法替代调整公告。开盘前外盘数据和分析师发布版本要核实时间、授权范围和证券映射 |

**单位按采集路径确认。** 下表用于对照同日同一证券。通用 Tushare 适配器的估值换手率已转小数。下游如需要百分数，读取 `daily_basic` 后乘 100 一次，不可直接改列名，也不可用普通换手率代替自由流通换手率。

| FullA 每日指标 | 同日 FullA 新版兼容估值分片 | 对照 |
|---|---|---|
| `turnover_rate` 小数 | `turnover_ratio` 小数 | 直接对照，旧分片先核单位 |
| `turnover_rate_f` 小数 | 物理附加列 `turnover_rate_f` 百分点 | 每日指标 × 100 |
| `circ_mv` 万元 | `circulating_market_cap` 元 | 每日指标 × 10,000 |
| `circulating_shares_10k` 万股 | `circulating_shares` 股 | 每日指标 × 10,000 |

## 改动后只验证相关数据源

1. 在需求清单登记消费字段和时间要求。复用 [契约和已接入字段](consumer-fields.md)，不在下游复制采集代码。先用[离线回放](consumer-replay.md)覆盖单位、空值、更正、冲突和重复执行。

   ```bash
   python -m pytest -q tests/test_fulla_demand.py tests/test_consumer_fields.py tests/test_consumer_replay.py tests/test_fulla_daily_basic.py tests/test_fulla_targeted_trial.py tests/test_fulla_backfill.py tests/test_fulla_snapshot.py
   ```

2. 补充源走[按表试采](fulla-trial.md)。以 `shareholder,option_stats` 为例，一次试采共用日历和日线参考日。查看 `trial.json` 中的 `sample_fields`，它只统计本次响应，避免旧记录掩盖新接口缺列。主行情走[主行情回放](../.github/workflows/verify-fulla-feeds.yml)，基础财报可按公告日单独试采。
3. 需要多年每日指标时，在 [FullA Historical Backfill](../.github/workflows/fulla-backfill.yml) 显式选择 `tables=daily_basic`，组合需求从 2021 年起，旧库迁移从 2016 年起。可与其他支持表名用逗号合并，`all` 保留原来七张表。默认 `dry_run=true`，在临时目录验收。命令行脚本会写入指定目录，只在可丢弃副本运行。
4. 每日指标回补只对已有 `stock_daily` 的日期取数。每个交易日至少 98% 的参考股票应有两种非负换手率和正流通市值，并且当日有 PB 样本。阈值用于发现截断，允许两路证券范围略有差异。已满足的交易日跳过，其他日期分页、去重、按月暂存，只追加未见的股票和日期。检查 `sessions`、`fetched_sessions`、`added_rows` 与各列非空率。另对照日历检查参考行情自身的缺日。
5. 财报按包括披露日的完整存储键补空，后续更正保留为新版本。行业主库只补当前观察，按[独立修订流程](fulla-history.md)核对有效区间。合并代码不会改动生产固定标签、下游依赖或 Drive 上的 `CURRENT`。发布后再用同一清单检查目标版本。

## 固定快照和历史批次

[全库核对](../.github/workflows/fulla-baseline.yml) 固定当前快照。使用本地完整副本可执行下列命令。

```bash
python -m scripts.fulla_baseline "$QDATA_ROOT" --report coverage.json
```

报告按 [115 张表的批次和目标频率](../scripts/fulla_policy.json) 汇总。每个项目分开列出必需和可选字段异常。每日面板对照当日实际出现的股票代码，额外标的可能是停牌或统计口径差异。缺日、缺证券、重复观测、列不存在、整列空值、披露日期倒置需要分别核实。通过校验只能说明报告对应同一批文件。行情自身完整性、样本范围、可见时刻和下游业务仍需另验。

| 批次 | 历史工作流可选表或其他入口 | 边界 |
|---|---|---|
| H0 | stock_daily、adj_factor、stk_limit_price、stock_valuation、stock_suspend、index_weight、index_components | 补日历确认的整日空洞。复权、估值和限价另补参考日线上存在而本表缺失的证券。源端仍缺标的会阻止该批发布 |
| H1 | daily_basic、money_flow | 对照日历与参考日线。资金流另列北交所差异，单位为元与股 |
| H2 | option_list、option_daily、option_stats、etf_option_iv_surface | 选择统计时同时处理合约和日行情。到期日与退市日取较早者，缺行情的交易日暂不计算 |
| H3 | industry 和[独立历史库](fulla-history.md) | 当日观察与历史重建分开 |
| H4 | fina_indicator、financial_balance、financial_income、financial_cashflow、audit_opinion、balance_detailed、cashflow_detailed、income_detailed、finance_indicators、goodwill | 以年份为边界。没有有效响应的季度及抽样审计不得作为完整历史发布 |
| H5 | shareholder、top_shareholders、top10_float_shareholders、shareholder_changes、equity_pledge、stock_pledge_detail、institutional_research | 户数和前十大股东按披露窗口查询。增减持、质押也受显式起止日期约束。冲突键拒绝替换 |
| H6 | etf_hist、fund_nav、etf_nav_premium、etf_share_flow | 份额缺公告时保留空公告日，按首次采集次日限制可见性。消费包另验公司行为、标的目录和已知时点 |
| H7 | bond_yield、currency_exchange_rate、gold_price | 国债分市场，境内曲线不能用美国数据填空。汇率来自欧洲央行完整历史。外部观测日期不代表发布时间 |
| H8 | [主行情回放](../.github/workflows/verify-fulla-feeds.yml)和[定向试采](fulla-trial.md) | 只验对应来源的实际范围，无授权的分钟、主题和新闻历史不自动扩展 |

历史工作流中的 `start_date`、`end_date` 约束日线、期权、股东披露及跨市场输入，包含首尾，必须落在所选年份内。财报、审计、增减持和质押仍按所选年份查询。先用一个月或一个年批试补，查看 `publishable`、各表状态、未匹配和覆盖统计。默认不指定 `checkpoint` 时试补不写远端。指定批次后，即使试补也会在原数据盘的私有暂存目录保存经过摘要校验的非空源页。仅同一北京时间日期、提交、凭据和参数的相同批次可复用。重跑重新核验生产基线，暂存页不等同于已发布快照。

仅对单表 `daily_basic`，若试补后主分支只有无关改动，可填同一 `checkpoint` 和试补的完整 `checkpoint_commit`。工作流检查祖先关系以及源端请求、转换、快照和依赖文件未变化，仍要求同一北京时间日期、凭据与区间。只复用通过摘要校验的原始页。使用当前代码和最新基线重新计算缺口，重做质量检查及发布前验证。历史版本中的代码和发布结果均不复用。

### 大批次前的只读抽查

[覆盖诊断工作流](../.github/workflows/fulla-baseline.yml) 留空时核对全库。以下两种抽查互斥，均不发布。

- 勾选 `sample_daily_basic` 时，只下载 2016 年起股票日线分区，核对每月首个交易日及各年末次交易日。按市场区分参考数量、源端缺行、行存在但关键指标缺失。不能用抽查证明其余日期连续。
- 指定 `history_tables`、`sample_start` 和 `sample_end`，对 [支持表](../scripts/fulla_backfill_sample.py) 逐组模拟回补。同一自然年内最多 31 天，财报请求覆盖所在年。期权依赖合并为一组，其他表各自在独立副本重建、读回和重复构建，按组保留结果。核对同一份真实快照的分片摘要，只下载相关兼容分片。任一组未通过，任务失败，其他组仍出具汇总。样本报告的 `publishable` 恒为 false。最终验收走主库工作流。

### 每日指标的市场范围

默认验收仍以全部参考股票的 98% 为门槛。历史试采显示部分年份的缺行集中于代码后缀为 `.BJ` 的证券。若目标只要求沪深，单表 `daily_basic` 可以显式设置 `require_sh_sz=true`，要求两个交易所分别有 PB 样本，沪深每一只参考证券的两种非负换手率和正流通市值全部有效。任一沪深证券未通过就拒绝整批。保留源端真实返回的其他证券，按日将北交所代码的缺口数写入报告和 `routine.historical_scopes.daily_basic`。该范围不能当作北交所完整覆盖。此选项不改变日常更新或默认门槛。断点只复用相同请求的原始页，即使更新了批次检查也要重新校验市场范围。

断点传输将同批次的本地页打包成一个不可变文件，检查整包和逐页摘要，仍可加载旧版逐页文件。多个每日指标试补区间可在同一北京时间日期用新批次合并。设置 `checkpoint` 和 `checkpoint_parts`，后者为按日期排序的 JSON 数组，每项包含原 `batch`、40 位 `sha`、`start` 和 `end`。区间需首尾相接并覆盖整个目标窗口。每个原批次的年份参数应与明确的起止日期一致。此时留空 `checkpoint_commit`。只重用匹配请求且校验通过的原始响应，未保存的页照常请求。发布前照常重建、回读和检查当前基线。

如果大批次跨过北京时间午夜，仅允许单个显式指定的每日指标归档在次日续跑。为唯一的 `checkpoint_parts` 条目指定原批次的 `sealed_day`（YYYY-MM-DD），目标截止日必须早于该归档日。只读取整包和各页摘要均正确的压缩包，按请求参数识别同一交易日完整的分页序列。缺末页的交易日重新整日请求，不混用两次截面。其他表、当日未闭合窗口以及散页不适用。新的运行使用独立批次并重做完整校验。

对于有确切历史空洞的期权统计，可以用 `tables=option_stats` 和 `option_ranges` 一次申请多个互不重叠的区间。每段写成 `YYYY-MM-DD/YYYY-MM-DD`，按日期顺序用逗号分隔。首尾与起止日期一致，每段分别核验交易日，合约与行情按实际有效期对账，缺失合约会按代码回查。任一指定区间不完整或已有值冲突均阻止整批发布。报告和回执记录实际覆盖区间，不把两段之间的缺口算作已验收。


## 维护、证据与重试

当其他进程正在发布时，长时间只读回放可选用 `dry_run=true`、`stable_baseline=true` 并留空 `checkpoint`。该回放与写入任务排同一个队列，开始后会独占当前版本直至验证结束。版本检查和备份要求不变。

使用[历史回补工作流](../.github/workflows/fulla-backfill.yml)。先在临时副本检查 `dry_run=true` 的汇总，发布时仍要校验最新基线。操作名可作为单独的 `tables`，按顺序执行多个窗口时用 `;` 分隔，每段写成 `操作名@YYYY-MM-DD/YYYY-MM-DD`。组内自带日期，表单中的 `start_year` 保持默认 2015，其他日期、断点和单表选项留空或保持关闭。一个阶段失败不切换生产指针。只读[历史抽查](../.github/workflows/fulla-baseline.yml)支持按月核实 `official_indices`、`option_iv_evidence` 及常规历史组。

| 操作 | 检查对象 | 核实与重跑 |
|---|---|---|
| [forecast_units](../scripts/fulla_release_units.py) | 历史业绩预告单位 | 仅核对业绩预告。按公告月取得市场清单，按公司合并跨月回查，同一公司同一日的全部报告期逐项比较。保留原金额、换算证据及未核实项。与解禁同时处理时选下一项 |
| [release_units](../scripts/fulla_release_units.py) | 业绩预告上下限与解禁股数 | 按公告日或解禁日选窗，核对全市场与单公司同日明细，保留原值及复核凭证。[预告](https://tushare.pro/document/2?doc_id=45)万元转元。[解禁明细](https://tushare.pro/document/2?doc_id=160)以股为单位，须由当日总股本和逐项百分比证实旧值放大万倍才缩小。带股东明细的旧档要求当日仅一名股东、一项解禁，公告日、股东名称及股份类型须逐项一致。只存股东人数的汇总档需人数与全部明细一致、无同名、同公告日、同股份类型，再复核数量和比例合计。数量无变化也复查单公司明细。换算时用摘要绑定原股东信息。带披露版本的业绩预告还须核对首次公告日、上年同期净利润、更新标志、摘要和变动原因。来源不明、重复、数据不符均留审 |
| [price_members](../scripts/fulla_price_members.py) | 复权因子及涨跌停价缺失的证券日 | 按交易日历和原始未复权日线定位缺键，按代码重查日线和目标接口。仅追加日期、代码和价格相符的记录。整日缺失另走 H0。按市场和年份查看 `unresolved_market` 与 `unresolved_year`，`complete` 仅在全部缺键补齐时为真 |
| [member_repair](../scripts/fulla_member_repair.py) | 指标、估值、股票换手率、资金流 | 以不复权股票日线为分母，按证券和缺口窗口重查。核对收盘、市值和已有换手率。按交易所、年份、挂牌前和零成交统计余量，后两种分类可能重叠。保留日线外的源记录 |
| [bse_aliases](../scripts/fulla_member_repair.py) | 北交所新旧代码 | 根据[新旧代码对照表](https://tushare.pro/document/2?doc_id=375)复核另一侧代码。仅在一一对应、上市日及以后、两侧无重复经济记录且原日线收盘核实时接受。保留原始证券日键，证据另记来源代码和映射摘要。与[北交所公告](https://www.bse.cn/service/code_mapping.html)对照，不能仅凭 920 前缀推断旧代码 |
| [halt_evidence](../scripts/fulla_halts.py) | 停牌原因和复牌日期 | 停牌原因来自与证券及停牌日期匹配的公开记录。复牌日期只写入同时有复牌标识和真实成交的记录。不向停牌日回填未来复牌时间 |
| [field_repair](../scripts/fulla_field_repair.py) | PCF、PEG、应付账款周转率 | 先补财报与计算基期。按披露时间计算，保留原值。新值同时写入对应的 `_字段名_source` 和 `_字段名_pub_date` |
| [verified_filings](../scripts/fulla_verified_filings.py) | 合并报表及其视图的可空字段 | 以报告期选窗，按证券、报告期、实际公告日核对。明确请求[利润表](https://tushare.pro/document/2?doc_id=33)、[资产负债表](https://tushare.pro/document/2?doc_id=36)、[现金流量表](https://tushare.pro/document/2?doc_id=44)及[财务指标](https://tushare.pro/document/2?doc_id=79)明细。多版本、既有金额矛盾或缺少核对依据时不补 |
| [verified_quotes](../scripts/fulla_verified_fields.py) | 同日行情、历史证券名称、利差、离岸汇率和完整周期换手率等 | 仅补缺值。证券名称取同日快照，周月换手率须先复核完整交易日和未复权量价。用前一个已核实的交易日对照人民币金价。离岸汇率单独查询 USDCNH |
| [history_metrics](../scripts/fulla_metrics.py) | 历史换手率、大宗交易和互联互通单位 | 跳过已核定版本。按同一证券和日期交叉核对。大宗交易复核价格、席位及量额。`market_spot` 对照同日已核定估值，`block_deal_summary` 对照同日全体已核定明细。同一行各金额必须支持相同换算。拒绝按数值大小推断单位。查看 `unit_unverified_reasons` 和 `unit_unverified_by_year` |
| [hygiene](../scripts/fulla_hygiene.py) | 股东、分红、估值、转债与期货 | 对有证据的缺失或错误值定向修正。只有同一报告、同一组实际数值且唯一可证的公告日才可使用 |
| [option_iv_evidence](../scripts/fulla_option_evidence.py) | 按交易日重建隐含波动率 | 对齐沪深交易所当日合约名单、调整标志、行权价、到期日、实际行情和已发布统计。当日行情和统计须完整。交易所收盘风险名单若恰好只少了所有当日到期合约，短期限剔除仍按原公式。部分日仅在既有指标和缺值位置相符时补缺键。检查 `pending_by_day`，已完整日不重复写入 |
| [option_iv_restate](../scripts/fulla_option_evidence.py) | 显式重算部分日的历史期权派生指标 | 在只读历史抽查核实差异后，单独指定区间。仅对原有键为完整键真子集的日期整日重算。原件留档并保留旧快照，核对原键、未触及数据、证据摘要与回读。完整日跳过，整日缺失由 `option_iv_evidence` 补。任一日校验失败停止整批。检查 `restated_by_day` 和 `recomputed_keys` |
| [official_indices](../scripts/fulla_official_indices.py) | 7 个指数的名单与权重 | 各自读取文件中的真实日期并核对当日交易、完整样本量、证券身份、同日成分和权重合计。国证名单仅披露部分权重时仅使用名单。按表、日期和指数保留下载时间、来源与摘要 |
| [etf_evidence](../scripts/fulla_etf_evidence.py) | ETF 份额可见时间 | 核对已提交清单、当前分片摘要及历史快照收录时间。没有公告的历史行，只能从最早可证收录日的次日 08:00 起使用。真实公告与接收证据分列，重跑不前移时点 |

`publishable` 表示本批符合切换要求。仍需检查 `complete`、`missing_days`、`benchmark_lag`、`unresolved`、`pending_by_day` 和争议行数。新增 0 行只说明本次未写入。可验证的完整交易日允许独立补齐，未确认的交易日仍保留缺口。相同来源生成两张表时，核实源数据影响范围要按底层事件去重。

### 隔离争议并验证其余公告

这两组也支持在[历史抽查](../.github/workflows/fulla-baseline.yml)中以 `history_tables` 分别试跑。检查 `window_rows`、`filled`、`methods` 和 `remaining_null`。后者统计窗口内本次参与计算的字段在目标列上仍为空的行数。执行通过可以没有新增，实际改善以 `filled_values` 为准。物理文件的 `_字段名_source` 记录来源和推导方法，可用 `store.read_paths` 复核。发布前同时核对分区的类型和非空计数。

历史回补和隔离试采均默认关闭 `confirmed_only`。此选项限于 `fund_nav`、`etf_nav_premium`、`shareholder`、`top_shareholders` 和 `top10_float_shareholders`。启用后，净值仅可隔离两次查询都明确无价格和公告、同一市场基金日唯一且其他指标一致的记录。正净值缺公告时，只有同一基金日、同价且原始指标一致的独立回执才可补入真实公告日。两次一致且都没有公告时单独隔离，无法复核的冲突仍阻断。股东披露按整份公告核验，单行存疑会保留整份原件。已有公告的存量键冲突仍会阻断本批发布。

试采显示 `scope_accepted=true` 表示限定范围通过。只要有隔离行，`complete` 仍为假。正式任务记录确认范围和隔离数量，私有原件保存在 `disclosure_review/`。检索历史结果可在 `manifest.json` 的 `routine.historical_scopes` 下按表和区间定位。不得把隔离数计作恢复数。

长区间按来源拆分，避免一笔披露争议导致无关的历史批次重跑。

- [股东公告](../scripts/fulla_filing_resolution.py)按公告日期分年、分窗口拉取。[股东户数](https://tushare.pro/document/2?doc_id=166)接口的起止日表示公告范围。[前十大股东](https://tushare.pro/document/2?doc_id=61)和[前十大流通股东](https://tushare.pro/document/2?doc_id=62)的起止日表示报告期，按 `ann_date` 逐自然日查询，包含周末。检查 `holder_window_count`、`holder_empty_windows`、`holder_years` 和 `holder_reasons`。按报告期分区的正式行数与按公告期计数可能跨年错位。
- [净值回补](../scripts/fulla_nav_history.py)逐市场和净值日分页。对异常值按基金代码再查日期段，必须逐日唯一匹配。查看 `nav_missing_sessions` 、`nav_unpriced_held`、`nav_unannounced_held` 和 `nav_announcement_recovered`。场内和场外分开计数，不能将相同的场内异常在溢价表再计一次。
- [发布校验](../scripts/fulla_backfill.py)逐年读取有年度分区的行情、份额、净值和股东数据。与物理总行数对比，年度结果为 `annual_rows_read`。日频数据还核对每年最后一个实际日期的接口返回数。无日期分区沿用完整读回。该检查只验证已收录的版本，缺失交易日和缺失证券须另行对照日历与参考行情。

### 估值与财务口径

- [主源检查](../scripts/fulla_readiness.py)和[例行写入](../scripts/fulla_sessions.py)对照每只成交股票的[同日复权因子](https://tushare.pro/document/2?doc_id=28)。最新交易日缺报时最多等待 30、90、180 秒再查，保留完整单次返回。诊断接口不参与写入，迟报仍未恢复则停止发布。
- 日终估值使用当日收盘数据和严格早于交易日披露的合并报表。上海时间 16:00 前按具体时间查询看不到当日估值。日期查询表示该日结束。新披露不全时保留缺值。
- PCF 使用当日总市值除以过去十二个月经营现金流量净额。总市值与同日 `daily_basic.total_mv` 按万元转元后交叉核对，分母不得为零。
- PEG 使用正的 `pe_ttm` 除以过去十二个月归母净利润同比增长的百分点数。仅使用正增长及可验证基期。该值表示已经披露的增长，不能当作预测增速。
- 应付账款周转率使用年初至报告期末营业成本除以上年末和本报告期末应付账款均值。保留累计口径，不年化。取数上界为该指标的实际披露日。

### 份额、净值与跨市场时间

[基金份额](https://tushare.pro/document/2?doc_id=207)按日分批请求，逐日读取至结束页并检查重复代码与日期。场外 `.OF` 记录只计入排除数量。场内 `.SH`、`.SZ` 还需按具体 ETF 清单选取。常规收录没有公告日的份额，从首次实际采集次日 08:00 起可见。实采跨午夜时按该批最后一页完成的北京时间确定收录日。同日公告也遵守交易日次日 08:00 的下限。净值按市场、基金代码、净值日及公告日核对，异常逐只重查，结果见 `nav_diagnostics`。场内净值和 ETF 溢价共享同一次源观测。

[美股收盘观测工作流](../.github/workflows/fulla-us-observations.yml)在北京时间周二至周六 07:10、08:40 和 15:30 采集 [SPY 收盘价](https://www.ssga.com/us/en/intermediary/etfs/state-street-spdr-sp-500-etf-trust-spy)与 [VIX 收盘值](https://www.cboe.com/tradable_products/vix/vix_historical_data/)。若发行人仅落后一个美股交易日，要求腾讯 SPY.AM 未复权日线和新浪日线在连续两个交易日的开高低收一致，并用发行人前一日收盘价交叉核对。Cboe 迟一个交易日时早班标明 `pending_vix` 并暂停写入，末班或手动采集仍缺会报错。以实际请求和收到时间为准，计划时间不能证明已经收录。独立文件保存在私有库的 `observations/us`，不会切换行情快照。手动执行默认只读。纽约交易日历超出已核实年份时停止。

将该私有目录同步至本地后，运行 `python -m scripts.fulla_us_observations preopen "$QDATA_ROOT/observations/us" --date YYYY-MM-DD`，日期填写拟使用数据的上海交易日。只选择 09:30 前实收、两源日期一致且对应最近已收盘美股交易日的版本。缺证据时报错。旧年份只有终值的记录不能用于证明当时开盘前已经可见。
