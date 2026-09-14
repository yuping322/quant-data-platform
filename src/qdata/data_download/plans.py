"""数据下载计划定义

将数据按业务特征分为三类：
- daily: 每日变化的数据（行情、指数、ETF净值等）
- bulk: 大批量低频数据（财务报告、宏观数据等）
- event: 事件驱动数据（涨停跌停、龙虎榜、集合竞价等），默认不每日同步，按需拉取
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from ..data import abstract_data_source as _ads  # noqa: F401  触发 Mixin 注册
from ..data._registry import AutoRegistry


@dataclass
class DownloadStage:
    """单个下载阶段配置"""

    tables: list[str]
    symbols: str = "all"  # "all", "indices", "etf_only", 或股票列表
    start_date: str = "2020-01-01"
    end_date: str | None = None  # 默认今天
    workers: int = 2
    # 默认 False：daily sync 走增量跳过路径（_needed_stock_daily_adjusts 等.），
    # 已存在的分区不再重读重写。需要强制重拉历史时由 CLI --force 显式启用。
    force: bool = False

    def to_dict(self, today: str) -> dict[str, Any]:
        return {
            "tables": self.tables,
            "symbols": self.symbols,
            "start_date": self.start_date,
            "end_date": self.end_date or today,
            "workers": self.workers,
            "force": self.force,
        }


@dataclass
class DownloadPlan:
    """下载计划"""

    name: str
    description: str
    stages: list[DownloadStage] = field(default_factory=list)
    default_workers: int = 2

    def to_staged_format(self, today: str) -> list[dict[str, Any]]:
        """转换为 DataFetcher.fetch_staged() 接受的格式"""
        return [stage.to_dict(today) for stage in self.stages]


# ===== 计划定义：从 AutoRegistry 派生 =====
# 每张表在哪个 plan/stage 组同步，由各 Mixin 的 TableDef.sync（见
# qdata/data/contracts/<domain>.py）声明；这里只保留每个 plan 的
# 描述文案和 default_workers（这两项不属于任何单张表，AutoRegistry 不派生）。
# 具体 stage 顺序、tables/symbols/start_date/workers/force 全部来自
# AutoRegistry.build().sync_plan_stages，不在这里手写。

_PLAN_DESCRIPTIONS: dict[str, str] = {
    "daily": "每日数据：行情、指数、ETF净值、限售股解冻等",
    "bulk": "批量数据：财务报告、估值、宏观数据、股东结构等",
    "event": (
        "事件驱动数据（按需拉取）：涨停跌停、集合竞价、龙虎榜、大宗交易、"
        "基金持仓、市场快照、行业每日、经济日历。"
        "每日同步全量较浪费，需要时单独运行。"
    ),
    "concepts": "概念板块列表及成分股数据",
    "funds": "基金、ETF、LOF 元数据（季频更新，按需同步）",
    "news": "新闻情感聚合（板块级+概念级，按需同步）",
    "static": "静态数据（一次性下载，几乎不变）：股票信息、交易日历、国债收益率、概念成分",
}

_PLAN_DEFAULT_WORKERS: dict[str, int] = {
    "event": 1,
    "concepts": 1,
    "funds": 1,
    "news": 1,
    "static": 1,
}


def _build_plan(name: str) -> DownloadPlan:
    snapshot = AutoRegistry.get().build()
    stage_dicts = snapshot.sync_plan_stages.get(name, [])
    stages = [
        DownloadStage(
            tables=list(sd["tables"]),
            symbols=sd["symbols"],
            start_date=sd["start_date"],
            end_date=sd["end_date"],
            workers=sd["workers"],
            force=sd["force"],
        )
        for sd in stage_dicts
    ]
    return DownloadPlan(
        name=name,
        description=_PLAN_DESCRIPTIONS[name],
        stages=stages,
        default_workers=_PLAN_DEFAULT_WORKERS.get(name, 2),
    )


DAILY_PLAN = _build_plan("daily")
BULK_PLAN = _build_plan("bulk")

# ===== ALL 计划：全部数据（daily + bulk 的 stage 拼接，不是独立同步计划）=====

ALL_PLAN = DownloadPlan(
    name="all",
    description="全部数据：daily + bulk",
    stages=DAILY_PLAN.stages + BULK_PLAN.stages,
    default_workers=4,
)

EVENT_PLAN = _build_plan("event")
CONCEPTS_PLAN = _build_plan("concepts")
FUNDS_PLAN = _build_plan("funds")
NEWS_PLAN = _build_plan("news")
STATIC_PLAN = _build_plan("static")


# ===== 计划注册表 =====

PLANS: dict[str, DownloadPlan] = {
    "daily": DAILY_PLAN,
    "bulk": BULK_PLAN,
    "event": EVENT_PLAN,
    "funds": FUNDS_PLAN,
    "news": NEWS_PLAN,
    "all": ALL_PLAN,  # = daily + bulk，不含 event
    "concepts": CONCEPTS_PLAN,
    "static": STATIC_PLAN,
}

# Alias: 有的脚本/历史参数还在用 "ondemand"
PLANS["ondemand"] = EVENT_PLAN


def get_plan(name: str) -> DownloadPlan | None:
    """获取指定名称的下载计划"""
    return PLANS.get(name)


def list_plans() -> dict[str, str]:
    """列出所有可用计划及描述"""
    return {name: plan.description for name, plan in PLANS.items()}


def preview_plan(plan: DownloadPlan, today: str | None = None) -> str:
    """预览下载计划（用于 --dry-run）"""
    if today is None:
        today = datetime.now().strftime("%Y-%m-%d")

    lines = [
        f"=== Download Plan: {plan.name} ===",
        f"Description: {plan.description}",
        "",
    ]

    total_tables = 0
    for i, stage in enumerate(plan.stages, 1):
        total_tables += len(stage.tables)
        syms = stage.symbols or "N/A"
        if isinstance(syms, list):
            syms = f"{len(syms)} symbols"

        lines.append(f"Stage {i}/{len(plan.stages)}:")
        lines.append(f"  Tables: {stage.tables}")
        lines.append(f"  Symbols: {syms}")
        lines.append(f"  Dates: {stage.start_date} ~ {stage.end_date or today}")
        lines.append(f"  Workers: {stage.workers}")
        lines.append("")

    lines.append(f"Total: {len(plan.stages)} stages, {total_tables} tables")
    return "\n".join(lines)
