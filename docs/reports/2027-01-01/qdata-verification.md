# QData 跨年补录与例行验收

承接[开发计划](../2026-12-30/qdata-development-plan.md)、[52 项审查](../2026-12-30/qdata-remediation.md)及[上一轮生产验收](../2026-12-31/qdata-operations.md)。日期按上海时间，快照编号保留原始时间标识。计数以对应批次为准，同一表在多轮重查中可能再次出现，不能把各轮隔离量相加。

## 已发布的历史与日更

| 运行 | 发布快照 | 核验结果 |
|---|---|---|
| [起点](https://github.com/yuping322/quant-data-platform/actions/runs/52884891262) | `snap_20261231020227_f7a9feb64c` | 行情至 2026-12-30，115 表，94,806,244 行。股票日线 2,915 个交易日，12,126,878 行 |
| [资金流及适用范围](https://github.com/yuping322/quant-data-platform/actions/runs/52946007163) | `snap_20261231111511_6c047cc903` | 补 268 行，合计 94,806,512 行 |
| [财报及视图](https://github.com/yuping322/quant-data-platform/actions/runs/52947045679) | `snap_20261231124937_c4dc684910` | 四张财报补 149,603 行，五张视图补 163,604 行，合计 95,119,719 行 |
| [期权历史](https://github.com/yuping322/quant-data-platform/actions/runs/52948300233) | `snap_20261231170524_f06232008e` | 新增 1,358 个交易日、9,478 行，全表 9,672 行。另有 2 天已完整，93 天待复核 |
| [净值与持股](https://github.com/yuping322/quant-data-platform/actions/runs/52967257724) | `snap_20261231175859_5c035faca8` | 仅覆盖 2025-12-22 至 26 日。基金净值、ETF 溢价、股东户数、前十大股东、前十大流通股东分别补 122,108、8,776、1、315、110 行 |
| [r6 定时日更](https://github.com/yuping322/quant-data-platform/actions/runs/53020419555) | `snap_20261231194525_b1c9b36b91` | 行情至 12 月 31 日，115 表、525 个分区、1,354 个兼容文件、95,425,041 行。股票日线增加 5,580 行，复权因子 5,587 行，ETF 日线 2,211 行。[补跑](https://github.com/yuping322/quant-data-platform/actions/runs/53070132397)核验后跳过重复写入 |

### 数据范围与不可替代的输入

- 截至 12 月 30 日，资金流与股票日线逐键对照仍缺 342,008 个证券日，其中北交所 336,185、深圳 3,632、上海 2,191，另有 562 个日线外键。每日指标缺 90,435 个证券日，估值缺 90,362 个，均集中在北交所。按当时上市日对照，分别有 75,667、75,611 个在上市日前。上市前、代码切换、可交易但源未返回分开核对。另有 247 个自由流通换手率缺值，不能拿普通换手率代用。
- 2012 至 2026 年财报按存储键和披露日核对。620 次公司复查未能确认争议版本，资产负债表 41 行、利润表 831 行、现金流量表 1,292 行共 2,164 行保持隔离。已经补入的历史字段不保证每家公司都有足够的滞后期和分母。
- 2025 年 12 月五日样本中，净值隔离 109 条，含 85 条场内记录。溢价引用这批场内观测，不重复计算争议。股东户数和前十大股东分别隔离 4、143 条。按披露日期筛选，不以报告期代替实际公告时间。
- r6 日更缺表 0、需重试 0，另有 18 张表待复核。其中 14 张存在同键差异或待核披露，三张情绪视图因新闻父表争议被阻断，业绩快报在本次窗口返回空。旧数据仍可按原截止日期读取。

## 代码开发与实采

- [证券目录修复](https://github.com/yuping322/quant-data-platform/commit/1472c3c)及[线上试采](https://github.com/yuping322/quant-data-platform/actions/runs/53095971759)核对 5,933 个证券代码，其中在市 5,587 个。347 个退市标识中有一个不符合普通代码规则，单独记录例外。审计意见用当次在市目录抽查 40 个样本。退市例外无法据此视为已解决。
- [跨市场和历史核对](https://github.com/yuping322/quant-data-platform/commit/799fcbb)修复了[早班采集失败](https://github.com/yuping322/quant-data-platform/actions/runs/53084131541)。[正式采集](https://github.com/yuping322/quant-data-platform/actions/runs/53096783334)在上海时间 2027-01-01 13:50:54 收到 12 月 31 日 SPY 与 VIX 收盘证据，写入私有观测库并逐字节读回。当天 09:30 前不可见。早班仅在 Cboe 晚一个交易日时标记等待，末班仍缺会失败。
- [行情主源复验](https://github.com/yuping322/quant-data-platform/actions/runs/53096800838)共记录两次拒绝，中间等待 300 秒。原价最终取得，末次失败为复权请求时连接关闭。日志只保留了末次失败阶段。指数和股票共用冷却期，三表均通过腾讯回退取得 22 行并验证日期和键。原生探针保留失败状态，不能把备用行情计为东方财富直连成功。
- [历史单位核对](https://github.com/yuping322/quant-data-platform/commit/de802d3)将同一天已验证的估值换手率、大宗交易明细与衍生表对齐。若同日明细未全部核定或同一行各金额尺度冲突，原值保持不变。零值本身不证明单位。
- [12 月期权预演](https://github.com/yuping322/quant-data-platform/actions/runs/53096820227)发现 20 天的部分旧曲面有指标差异。仅追加路径按预期拒绝把旧算法指标与新算法结果混在同一天。


## 正式修复与试采的区别

[历史字段发布](https://github.com/yuping322/quant-data-platform/actions/runs/53095367186)在快照 `snap_20270101062551_e3f2f73c0c` 补入 PCF 11,797,243 个、PEG 4,741,890 个和应付账款周转率 203,562 个。115 张表仍有 95,425,041 行。补入数统计字段值，三个字段不能相加作为新增记录数。计算方法与可见时点见[消费说明](../../consumer-demand.md)。

[到期日抽查](https://github.com/yuping322/quant-data-platform/actions/runs/53097466085)按交易所收盘风险名单区分当日到期的 278 份合约，2025-04-23 可补 9 行。[完整区间预演](https://github.com/yuping322/quant-data-platform/actions/runs/53098425190)用 [9b344b0](https://github.com/yuping322/quant-data-platform/commit/9b344b0) 对 2026-11-27 至 12-28 共 22 天重算 176 个已有键，另补 22 个缺键。严格追加与显式整日修订分开执行，前者遇到差异不能改写旧键。后者只接受已核定的行情、交易所当日清单和统计，并保存原始分片及各日摘要。


## 联合验收和主源复验

[首次联合回放](https://github.com/yuping322/quant-data-platform/actions/runs/53096763630)的日更、周更均无缺表和需重试项。月更核验前生产快照切换，工作流按预期失败，未发布。[b718eee](https://github.com/yuping322/quant-data-platform/commit/b718eee) 将联合验收加入生产互斥队列，单模式只读回放仍可并行。

[新闻及竞价试采](https://github.com/yuping322/quant-data-platform/actions/runs/53108519318)验证同一新闻在不同发布日期和不同版本的身份，新闻原文、快讯、个股新闻与三张情绪视图均通过。集合竞价开盘检查通过，业绩快报核准既有资料。[事件和净值试采](https://github.com/yuping322/quant-data-platform/actions/runs/53108522203)仍识别到席位、回购、公告分类、股东户数、前十大股东及两张净值相关表的差异。试采流程成功仅表示执行完毕。

[后续直连核验](https://github.com/yuping322/quant-data-platform/actions/runs/53109389685)在 [d8c6a4b](https://github.com/yuping322/quant-data-platform/commit/d8c6a4b) 上取得 3/3 直连、0 回退、0 不可用。ETF、指数、股票各返回 22 行。交易日、分区、唯一键检查通过。该结果覆盖本次样本，保留主源限流和备用来源标注。


## 北交所身份及事件核对

[正式批次](https://github.com/yuping322/quant-data-platform/actions/runs/53095489785)生成 `snap_20270101075354_3d75968cf8`。115 表、525 个分区、1,349 个兼容文件，95,467,860 行。对照 2015 年起 2,916 个交易日、12,132,458 条股票日线，采用 248 组核定的新旧代码，分别对每日指标与资金流各发 248 个代码查询。244,713 个待确认证券日中，满足同日收盘等交叉核验的返回为 0。没有使用代码相似度、上市日前行情或缺失填零的方式推测源值。

| 表 | 北交所上市前 | 北交所上市后 | 北交所未映射 | 沪深 | 剩余缺口 |
|---|---:|---:|---:|---:|---:|
| 每日指标 | 73,675 | 13,853 | 2,907 | 0 | 90,435 |
| 股票估值 | 73,621 | 13,838 | 2,903 | 0 | 90,362 |
| 资金流 | 73,917 | 244,713 | 17,555 | 5,823 | 342,008 |

上表按正式映射的上市日分类，取代此前初筛的上市前估算。自由流通换手率仍有 247 处缺值。表中缺口按证券日计算，不等于整日断档。

股东增减持新增 15 行。股权质押和质押明细分别新增 21,402 行，合计新增 42,819 个物理记录。质押两表共用来源，不能视为两倍独立事件。两份投影各隔离 35,922 条冲突和 245 个既有键差异。增减持隔离 56 条和 2 个既有键差异。龙虎榜明细核对 2026 年第四季度 61 个交易日，2,282 条旧席位身份未能安全还原，未以席位顺序猜测原始身份。

[试采的单位复验](https://github.com/yuping322/quant-data-platform/actions/runs/53110526357)中，模拟换算前行情快照和大宗交易汇总均报差异，换算后两表均通过。[公告及持股试采](https://github.com/yuping322/quant-data-platform/actions/runs/53110522766)中，公告分类复验通过，股东、席位、回购与净值仍有隔离记录。


## 后续检查

[直连复测](https://github.com/yuping322/quant-data-platform/actions/runs/53113542379)再次遇到上游限流，三路都通过腾讯回退保住有效日期和分区。直连存在间歇性故障。独立的[生产源回放](https://github.com/yuping322/quant-data-platform/actions/runs/53112072084)通过。

[首轮份额历史回补](https://github.com/yuping322/quant-data-platform/actions/runs/53096092743)触及每个交易日 12 页的旧上限，未发布。[eddcfeb](https://github.com/yuping322/quant-data-platform/commit/eddcfeb) 将历史与例行统一为每页 1,000 行，最多请求 60 页，必须取得短页或空页才能结束。日期错位、重复键和未见结束页仍阻断写入。接口定义见 [Tushare 基金规模](https://tushare.pro/document/2?doc_id=207)。未取得公告日时用实际收录时间，不把重采当成历史当日已知。

生产验收分为三步。先检查同一基线下日、周、月三种模式。随后固定已验收的提交，按真实调度跟踪连续 5 个交易日、周更及月更。最后从正式指针进行独立读回和覆盖核验。手动回放、预演与补历史均不计入自然调度。


## 份额及历史清理复验

[异常值清理](https://github.com/yuping322/quant-data-platform/actions/runs/53097432764)产生 `snap_20270101095434_cf4d2c0796`，行数保持 95,467,860。对有效收盘价所对应的非正开、高、低价，可转债在无成交量额且三价全零时置空 63 个字段，商品期货置空 7,716 个字段。2,923 条股东户数和 5 条分红缺可靠披露证据，保留原档及争议标记。

[分页探针](https://github.com/yuping322/quant-data-platform/actions/runs/53116944886)确认 2026-09-30 一次交易日实际有 26,640 条基金规模记录，其中仅 2,235 条为沪深代码。[修复后核对](https://github.com/yuping322/quant-data-platform/actions/runs/53119572482)在 9 月 29、30 日保留 4,014 条场内份额、排除 24,412 条场外记录。场内代码只表示所在市场，消费端仍需按自己的 ETF 清单筛选。[原生抽查](https://github.com/yuping322/quant-data-platform/actions/runs/53120702393)有 24 个样本直接通过，不代表所有外部接口持续可用。

[审计首次失败](https://github.com/yuping322/quant-data-platform/actions/runs/53112077480)由 DuckDB 查询未读完导致。[9d4a431](https://github.com/yuping322/quant-data-platform/commit/9d4a431)修复后[复查](https://github.com/yuping322/quant-data-platform/actions/runs/53119067852)已能生成汇总，但末次指针对比发现另一批写入已发布。全库审计改用生产互斥队列，保留最后的指针对比。按表抽查仍可独立执行。


## 单位、期权与发布版本

[指标发布](https://github.com/yuping322/quant-data-platform/actions/runs/53097449770)生成 `snap_20270101105924_355636b1f7`，共 95,467,860 行。[独立回放](https://github.com/yuping322/quant-data-platform/actions/runs/53132373616)在 50,183 条行情快照样本和对应大宗交易汇总上未再报告字段冲突。

| 表 | 单位已验证 | 其中已换算 | 尚无一致依据 |
|---|---:|---:|---|
| 行情快照 | 139,422 | 128,265 | 0 |
| 大宗交易汇总 | 25 | 23 | 0 |
| 股票估值 | 本轮未新增 | 0 | 198 条，缺同日参照 73，值冲突 125 |
| 大宗交易明细 | 本轮未新增 | 0 | 12,687 条，旧成交身份冲突 |
| 互联互通 | 本轮未新增 | 0 | 482 条，值冲突 396，源值缺失 86 |

[完整三模式演练](https://github.com/yuping322/quant-data-platform/actions/runs/53123762878)从该快照分别构建三个临时副本，日更、周更、月更均为 0 缺表、0 待重试、0 原件替换。待复核分别为 8、15、20 张，月更股票公告使用备用来源。日更待核为龙虎榜明细、ETF 溢价、财务指标、基金净值、回购、股东户数、证券目录及前十大股东。各模式均验回同一正式指针。

[发布提交](https://github.com/yuping322/quant-data-platform/commit/50cc84f)将例行和补跑固定在 [r7](https://github.com/yuping322/quant-data-platform/tree/routine-lake-v2-r7) 对应的 `be24b9963339324a18e3573a706098b4bd0ad8bf`。调度证据只计同一提交、同一已核回执，按实际日历核对，存入私有 `routine-evidence`。独立历史任务使用各自启动时的提交，不能从最新主线推断生产写入版本。

[期权正式重算及补录](https://github.com/yuping322/quant-data-platform/actions/runs/53134871759)生成 `snap_20270101142215_a49563be17`，115 表、525 个分区、1,350 个兼容文件，共 95,468,380 行。22 个部分日保留并重算 176 个已有键，补 22 行。另 71 个到期日补 498 行，核对 17,042 份当日到期合约。共 1,454 个交易日、10,201 行，待补天数为 0。此前[组内外日期重复](https://github.com/yuping322/quant-data-platform/actions/runs/53099333474)曾引起任务在下载后停止，[72c38b2](https://github.com/yuping322/quant-data-platform/commit/72c38b2)将参数检查提前到数据下载前。

[早期份额核对](https://github.com/yuping322/quant-data-platform/actions/runs/53158384290)对 2015 年 1 月 20 个交易日的合规沪深范围核实了 3,700 行，另排除 123 条普通场外代码。19 条场外旧标识及 3 条不规范场内标识另留原件。范围可用，完整性检查仍标为未通过。未根据后缀猜测现代代码。
