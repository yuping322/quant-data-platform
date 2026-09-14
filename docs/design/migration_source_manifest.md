# 迁移来源清单

- 来源仓库：`analysis_v2`
- 来源路径：`/Users/yuping/Downloads/git/analysis_v2`
- 参考 commit：`0b2003c5aa85c1f0abe5ae72863725144dda40b9`
- 迁移日期：2026-09-11
- 目标仓库：`quant-data-platform`
- Python 命名空间：`qdata`

## 当前复制范围

- `analysis_v2/schemas` → `qdata/schemas`
- `analysis_v2/core/store`、数据侧 core 子集 → `qdata/core`
- `analysis_v2/data` → `qdata/data`
- `analysis_v2/data_download` → `qdata/data_download`
- `analysis_v2/data_quality` → `qdata/data_quality`
- 数据相关测试的代表性子集 → `tests/`

迁移采用可追溯的机械复制加命名空间重写；后续每次从来源仓库同步时，应更新本文件的 commit 和差异说明。边界业务模块暂时随副本保留，见 `migration_status_20260911.md`。

