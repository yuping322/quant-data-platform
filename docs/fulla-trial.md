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
