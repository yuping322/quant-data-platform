# 可回放的历史修订

[独立写入任务](../.github/workflows/fulla-history.yml) 手动或每月 6 日运行。复用 FullA 的 Tushare 配置、全市场日线交易日期、分页检查、金额转换和 QData 的 IngestionService 与 Catalog。只读取原主快照，按最近 320 个有报价的交易日重取 daily_basic。申万一级按 SW2021 的最新和历史成分重建，纳入与退出日均包含在有效区间中。缺口不回填，冲突按 [清洗逻辑](../scripts/fulla_history_sources.py) 留痕或排除。

独立目录为 FullA 根下的 `history/releases/<id>`。传输和回读校验完成后才更新 `history/CURRENT.json`。该指针只含 id 与 manifest.json 的 SHA-256。主库 snapshots/CURRENT、原分区和兼容归档均不改写。跨版本回放按完整 id 和摘要固定读取。工作流只有读仓库权限，密钥只在受信任的 main 分支写入步骤可见。

- stock_valuation 的市值单位为元、换手和股息率为百分点，按交易日取值，逐日最少 4000 个正市值。交易日和实际采集时间分开保存。
- industry 保留 symbol、industry_l1、in_date、out_date 和本次采集日期。不能把首次进入日期当作历史抓取时间。逐日要求至少 4000 个有效行业成员。
- 这两张表是历史修订集，不能视作当时已经观测到的原始资料。需保留 observed_at，禁止用来证明历史信号当时可用。既有日更不依赖此任务。
