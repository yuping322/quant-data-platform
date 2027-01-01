# 按表试采 FullA 补充数据

修改一批补充源后，先跑离线用例，再用 [FullA supplement trial](../.github/workflows/fulla-trial.yml) 试采。选 `main`，在 `datasets` 填入逗号分隔的表名，例如 `shareholder,option_stats`。两张表共用一次下载、快照构建和验证。保留默认值 `all` 可做完整试采。

| 输入 | 实际试采 | 直接复用的样本 |
|---|---|---|
| `shareholder,option_stats` | 股东户数、期权清单、期权日行情，再生成期权统计 | 交易日历、日线参考日和各表原有记录 |
| `theme_stock` | 概念列表、概念成分，再生成主题成分 | 交易日历、日线参考日和各表原有记录 |
| `balance_detailed` | 从已披露合并报表生成明细 | 另取 `financial_balance`，不会联网重拉财报 |
| `market_spot` | 从同日价格和估值生成行情 | 另取 `stock_daily` 及 `stock_valuation` 的近期分片 |

**定向试采支持补充表和财报。** 在 disclosures 传入财报表名，可用 announcement_date 指定单个公告日。填写财报时，datasets=all 表示仅运行所选财报。 依赖由 [trial_plan](../scripts/fulla_supplement.py) 自动展开并去重。未指定重新采集的主行情和基础财报只使用已有样本。主行情接口变更用 [主行情回放](../.github/workflows/verify-fulla-feeds.yml)，财报采集变更先做公告日试采，再做完整试采。

## 本地复现

使用包含 `market_data/` 的样本根目录。定向模式只在该目录写入或更新 `trial.json`，不改样本和现有 `CURRENT`。命令会按所选源访问网络，需相应的权限和依赖。

```bash
python -m pytest -q tests/test_fulla_targeted_trial.py
python -m scripts.fulla_trial /tmp/fulla weekly --datasets shareholder,option_stats
python -m scripts.fulla_trial /tmp/fulla monthly --datasets theme_stock
```

可加 `--manifest /tmp/fulla/snapshots/<id>.json`，按该版本的兼容分片清单挑选并校验 SHA-256。GitHub 定向试采自动固定 `snapshots/CURRENT` 指向的已提交版本。省略 `--datasets` 会执行原来的完整试采，在样本根目录中构建快照，仅可用于可丢弃副本。

## 判读结果

`weekly` 和 `monthly` 沿用[补采窗口](fulla-coverage.md)。定向模式会在临时目录重复构建并核对快照，缺表、接口失败、部分缺失、延期和超龄等异常按所选范围判断。查看 `trial.json` 的 `requested`、`archived_inputs`、`source_snapshot`、`supplement` 和 `health`。历史去重后新增零行可能正常，冲突、空响应和备用源仍需查看 `review` 和 `fallback`。定向通过仅说明本次所选样本通过检查，不能证明全市场历史覆盖，也不会发布到 Drive。

### 跨日期批量回补

同一轮要修复多个范围时，在 [FullA Historical Backfill](../.github/workflows/fulla-backfill.yml) 的 `tables` 输入框中传入 2 至 8 组明确的操作和闭区间。各组用分号隔开，同组多张表用逗号隔开。以下示例先补缺失合约行情和统计，再重算另一段已有统计。

```text
option_stats@2025-03-31/2025-05-28;option_stats_rebuild@2026-11-27/2026-12-29
```

首次运行保留默认的 `dry_run=true`，其他参数保留默认值。正式发布仍要重新核验当前生产基线。每组使用上一组已验证的本地快照，检查行数、幂等性和无本地目录索引的读回结果。首组失败或不可发布时中止，整批不会切换线上指针。仅当整批可发布、备份和远端核对通过，才将生产指针切到最后一组的快照。资金流仍按年验收，跳过年份单列。报告中的 `stages` 记录实际处理的窗口，`results` 保留逐表详情。

每个操作只写一次，日期范围从 2015 年起且不得晚于上海观察日。财报按范围所在的整年取数，`compat_compact` 仍处理整个历史布局。`daily_basic` 涉及市场覆盖范围选择，单独执行。跨组任务不复用外部断点。多组共用原任务的时间预算，超长的逐日或逐证券请求可拆分运行。

## 股东并列名次与更正时点

同一公告中的并列名次不会被重新编号。股东名称、持股数和并列名次经整份公告及独立来源核对后，`public_holder_checks.named_ties` 提供以股东名称区分的整份记录回执。按名次存储的主表仍保留待复核状态。具备原始证据目录的读者可用 `scripts.fulla_holder_witness.read_confirmed_ties(source, receipt, as_of=...)` 核对回执及读取当时已观测的并列名单。试跑只保留汇总，临时文件不会发布。

财务指标、基金净值和溢价的历史更正若没有明确生效时刻，原始发布时间保持不变。经独立查询及双向核验通过，`observation_version` 记录新观测的时间和文件摘要。使用 `scripts.fulla_confirmed_observations.read_observation_version(source, name, version, as_of=...)` 按回执单独读取。两个入口的 `source` 都指向兼容副本的 `market_data` 目录，`as_of` 须带时区。早于复核时刻的查询不会看到这些后续观测。

如果旧财报另含无法单独复核的历史指标，`field_observation_version` 仅保存可逐项复验的字段变更。批量与单公司两次查询须覆盖相同的新值并逐项一致，且所有争议项都要有证据。通过 `scripts.fulla_confirmed_observations.read_field_observation_version(source, name, version, as_of=...)` 按指定时刻读取变更明细。旧指标和整版报表不会被这些明细替换。
