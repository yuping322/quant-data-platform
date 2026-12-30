# QData 生产验收与未决记录 · 2026-12-31

接续[52 项复核](../2026-12-30/qdata-remediation.md)。时间均为北京时间。行情截止 2026-12-30。各次正式发布单独读回，兼容文件数与正式分区数分列。详细快照链见[发布索引](../README.md)。

| 正式运行 | 读回快照 | 表数 | 分区 | 兼容文件 | 总行数 |
|---|---|---:|---:|---:|---:|
| [r6 手动周更](https://github.com/yuping322/quant-data-platform/actions/runs/52747768165) | `snap_20261230153655_dff317db53` | 115 | 486 | 1,582 | 94,412,778 |
| [资金流和目录整理](https://github.com/yuping322/quant-data-platform/actions/runs/52835624608) | `snap_20261230221118_8dc9707ef3` | 115 | 486 | 1,243 | 94,412,778 |

## D-01 期权覆盖

[独立读回](https://github.com/yuping322/quant-data-platform/actions/runs/52774986072)对照 `snap_20261230134432_ca788de346`，2021 年起至 2026-12-29 的 1,452 个股票交易日全部有期权行情和统计。逐日缺行情、缺统计、合约键异常、统计键异常、总量不平和认沽认购比异常均为 0。[验收程序](../../../scripts/fulla_baseline.py)按成交量计算认沽认购比，分母为零时要求比值为空。期权持仓的两种口径仍分列。

12 月 30 日周更另增 1,262 条期权行情、9 条统计、9 条波动率。三表分别为 1,261,832、10,192、194 行。期权统计已从冲突恢复正常。历史波动率仍受当时行权价证据限制。

## D-07 周更实跑

[固定版本 r6](https://github.com/yuping322/quant-data-platform/tree/routine-lake-v2-r6)覆盖三种模式回放。正式周更新增 5,577 条股票日线。缺表、待重试、备用源均为 0，仍有 21 张待复核表。此前的 14 张是 r5 日更范围，两次分母不同。概念情绪和 ETF 份额分别补入 275、1,801 条，最近观测日均为 12 月 29 日。无可核实公告的份额按实际采集次日 08:00 可见，不能前移到原交易日。

| 周更回执状态 | 表 | 处理依据 |
|---|---|---|
| 依赖阻断，1 张 | audit_opinion | stock_info 有 5 条名称和 1 条行业差异，年度审计另用逐股历史核验 |
| 空返回，1 张 | performance_express | 最新 11 月 6 日。保留空响应，等待新披露 |
| 旧键或采集时点差异，4 张 | broker_recommend、dragon_tiger_detail、repurchase、shareholder_changes | 月度推荐有 86 个采集日差异。[主线修复](https://github.com/yuping322/quant-data-platform/commit/418f51e)已区分采集日与业务月份。后三张分别有 667、265、8 个旧身份待核 |
| 行情与净值差异，4 张 | call_auction、chip_distribution、etf_nav_premium、fund_nav | 竞价检查 50 只，8 只量额有差异。筹码 54 键变化，两类净值各有一处变化 |
| 财报与股东差异，5 张 | fina_indicator、financial_income、shareholder、top10_float_shareholders、top_shareholders | 财务指标 4 键和利润 2 键发生变化。部分股东公告早于报告期，保留隔离 |
| 其他身份与修订，6 张 | analyst_report、eco_calendar、insider_trade、restricted_release、stock_announcement、stock_info | 核对研报标题、日历事件、变动类型、解禁数量、公告分类及证券信息。不能只按最后一次抓取覆盖旧值 |

[复核文件预演](https://github.com/yuping322/quant-data-platform/actions/runs/52791514036)发现 19 份旧键文件，九张支持表对应其中 10 份。期权统计 1 条与月度推荐 86 条可核实，另 8 份不能整份确认，9 份未自动处理。[归档流程](../../../.github/workflows/fulla-review.yml)默认只读。正式归档要求同一快照、完整原件、唯一业务键和非空业务字段一致，月度推荐只排除采集日及技术来源字段。保留收据引用的原路径，不以归档改变历史健康状态。

## D-04、D-06、D-09 资金流和兼容目录

- 2015 至 2026 年共 2,914 个交易日，截止 12 月 29 日。12 年均通过年度验收，跳过 0 年。写入 11,773,994 个真实净量值，按股记录。资金流总行数保持 11,785,164，新增证券日 0。按股票日线比对仍缺 342,276 个证券日，北交所 336,185 个，其他市场 6,091 个。不以净额换算净量。
- 每日指标有 12,036,443 行。上一轮沪深覆盖补齐后，2015 年起相对股票日线的缺口共 90,435 行。交易范围、无成交、尚未取得的源值要分开核实。
- shibor_rate、concept_list、convert_bond_list、etf_list、fund_list、name_history、stock_info 共七张表的历史基表原字节移入同名目录。下游应使用正式快照或遍历分片目录。需要平铺文件时，从同一快照另行导出。
- 每日指标和资金流压实为年度文件，资金流另留最近十个交易日文件供在线健康检查。替换前验证原件 376 份，新增 31 份、原位更新 6 份、退出旧路径 370 份。总行数不变，兼容文件净减 339 份。

## 发布中断、恢复和排队

[首次合批](https://github.com/yuping322/quant-data-platform/actions/runs/52769719623)在发布阶段耗尽 72 分钟。约 58 分钟用于校验和上传不可变分区。746 份原件已打为 21 个备份卷。自动恢复检查发现 49 个文件大小不一致后停止，`CURRENT` 未切换。`snap_20261230181302_fb90a9ea53` 不是正式发布记录。[延迟的日更](https://github.com/yuping322/quant-data-platform/actions/runs/52813866998)在下载阶段停止，避免使用中间目录。

[独立恢复](https://github.com/yuping322/quant-data-platform/actions/runs/52827382895)比对 777 个候选文件，恢复 113 个变化或缺失的原件。完整复查 115 张表、1,582 个兼容文件和基线指针后，确认与周更快照相同。后续拆分资金流和历史指标。[大批量传输模式](https://github.com/yuping322/quant-data-platform/commit/4bfff5e)通过 `transfer_heavy=true` 启用，不与断点模式混用，分别为计算、发布和恢复分配 69、109、65 分钟。[进程控制](https://github.com/yuping322/quant-data-platform/commit/b758b88)在替换前复算剩余时间，在工作流硬截止前停止传输进程组。

[定时日更挤掉旧待执行回补](https://github.com/yuping322/quant-data-platform/actions/runs/52789770606)后，[六条生产写入路径](https://github.com/yuping322/quant-data-platform/commit/d8489f9)采用同一串行组和 [GitHub 等待队列](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency)。旧版日更从等待转为运行时，仍取消了同组两条等待任务，恢复结束后已重新排队。actionlint 1.7.12 不识别新字段 `queue`，本地只过滤这一条语法诊断，六份队列配置另由回归测试逐一验证。

## 继续观察

保留有历史引用的版本、未确认争议和发布回滚证据。回补及手动周更不能替代连续五个自然交易日、自然周更与自然月更。12 月 30 日周更尚未取到 11 月 30 日以后的新指数成分和权重，不能从月末日历推断调样。海外时点、历史份额公告、估值 PCF/PEG 和没有真实同义来源的财报字段仍有使用限制。
