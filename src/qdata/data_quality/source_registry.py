# ruff: noqa: S106 (env var names, not passwords)
"""数据源注册中心 —— QA/eval 路径的唯一真相来源。

集中管理所有数据源的**客观元数据**（token 要求、是否挂起、超时建议、QA 优选排序）。
不包含主观可靠性评分（后者留在 trust.py）。

注意：此注册中心服务于 data_quality/ 下的 QA/校验/抽查模块。
不替代 router.py 的生产路径优先级系统，两者目的不同：
- router.py：取到最全的数据（akshare 优先）
- 本注册中心：多源交叉校验（优先稳定、免 token、独立的源）
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import ClassVar


@dataclass
class SourceMeta:
    """数据源的客观元数据"""

    name: str  # "akshare"
    token_env: str | None = None  # "ANALYSIS_TUSHARE_TOKEN"，None 表示不需要 token
    is_hanging: bool = False  # 已知会在特定环境（如无头）下挂起
    default_timeout: int = 25  # 建议的每源超时秒数


class SourceRegistry:
    """数据源注册中心。

    用法：
        from qdata.data_quality.source_registry import registry
        sources = registry.get_qa_sources("stock_daily")
    """

    # ==================== 客观元数据 ====================

    SOURCES: ClassVar[dict[str, SourceMeta]] = {
        "akshare": SourceMeta("akshare", default_timeout=25),
        "eastmoney": SourceMeta("eastmoney", default_timeout=15),
        "tushare": SourceMeta("tushare", token_env="ANALYSIS_TUSHARE_TOKEN"),
        "baostock": SourceMeta("baostock", is_hanging=True, default_timeout=30),
        "lixinger": SourceMeta("lixinger", token_env="ANALYSIS_LIXINGER_TOKEN"),
        "tickflow": SourceMeta("tickflow", token_env="ANALYSIS_TICKFLOW_TOKEN"),
        "joinquant": SourceMeta("joinquant", token_env="ANALYSIS_JOINQUANT_TOKEN"),
        "bigquant": SourceMeta("bigquant", token_env="ANALYSIS_BIGQUANT_TOKEN"),
        "efinance": SourceMeta("efinance", default_timeout=20),
        "mootdx": SourceMeta("mootdx", default_timeout=15),
        "newsnow": SourceMeta("newsnow", default_timeout=15),
    }

    # ==================== QA 视角的源优先级 ====================
    # 排序原则（按优先级从高到低）：
    #   1. 稳定、免 token、响应快 → 排前面
    #   2. 需要 token 但数据质量高 → 中间
    #   3. 已知会挂起或不可靠 → 排除（不在列表中）
    # 仲裁基准：以 validation.py 现有优选顺序为基线（已在每日校验中验证），
    #   补充 router.py 中出现的但 validation 没覆盖的源。
    #
    # 方法名约定：使用 comparator.py 中 ComparisonConfig 的命名
    # （即 "stock_daily"、"valuation" 等短名称）。

    _METHOD_QA_PREFERRED: ClassVar[dict[str, list[str]]] = {
        # 日线行情：eastmoney(稳定免token) > akshare(数据全) > tushare(需token)
        "stock_daily": ["eastmoney", "akshare", "tushare"],
        # 估值
        "valuation": ["eastmoney", "akshare", "lixinger"],
        # 财务指标
        "finance_indicators": ["eastmoney", "akshare"],
        # 北向资金
        "north_money": ["eastmoney", "tushare"],
        # 指数日线
        "index_daily": ["eastmoney", "akshare"],
        # 资金流向
        "money_flow": ["eastmoney"],
        # 融资融券
        "margin_trading": ["eastmoney", "akshare"],
        # 行业日线
        "industry_daily": ["eastmoney", "akshare"],
        # 龙虎榜
        "dragon_tiger": ["eastmoney", "akshare"],
        # 基金净值
        "fund_nav": ["eastmoney", "akshare"],
    }

    # 通用抽查源（不区分方法）
    QA_SPOT_CHECK_SOURCES: ClassVar[list[str]] = ["eastmoney", "akshare"]

    # ==================== 查询方法 ====================

    def get_qa_sources(
        self,
        method: str,
        *,
        available_only: bool = True,
        exclude_hanging: bool = True,
        exclude_missing_token: bool = True,
    ) -> list[str]:
        """返回 QA 用途的源列表（按优选顺序，已过滤不可用/挂起/缺 token）。

        Args:
            method: 方法名（如 "stock_daily"、"valuation"），用于查优选排序。
                     未注册的方法回退到 QA_SPOT_CHECK_SOURCES。
            available_only: True 时只返回实际可 import 的源。
            exclude_hanging: True 时排除已知会挂起的源。
            exclude_missing_token: True 时排除需要 token 但未配置的源。
        """
        preferred = self._METHOD_QA_PREFERRED.get(method, self.QA_SPOT_CHECK_SOURCES)

        if available_only:
            from .sources import available_sources  # noqa: PLC0415

            _available = set(available_sources())
            preferred = [s for s in preferred if s in _available]

        if exclude_hanging:
            preferred = [s for s in preferred if not self.is_hanging(s)]

        if exclude_missing_token:
            preferred = [s for s in preferred if not self._is_missing_token(s)]

        return preferred

    def get_all_sources(
        self,
        *,
        available_only: bool = True,
        exclude_hanging: bool = True,
        exclude_missing_token: bool = True,
    ) -> list[str]:
        """返回所有已注册源（按 SOURCES 注册顺序），用于 availability 全量测试等。"""
        from .sources import available_sources  # noqa: PLC0415

        result = list(self.SOURCES.keys())
        if available_only:
            _available = set(available_sources())
            result = [s for s in result if s in _available]
        if exclude_hanging:
            result = [s for s in result if not self.is_hanging(s)]
        if exclude_missing_token:
            result = [s for s in result if not self._is_missing_token(s)]
        return result

    def get_meta(self, name: str) -> SourceMeta:
        """获取源的完整元数据。未注册的源返回默认空元数据。"""
        return self.SOURCES.get(name, SourceMeta(name))

    def is_hanging(self, name: str) -> bool:
        """检查源是否已知会挂起。"""
        return self.SOURCES.get(name, SourceMeta(name)).is_hanging

    def requires_token(self, name: str) -> bool:
        """检查源是否需要 token。"""
        return self.SOURCES.get(name, SourceMeta(name)).token_env is not None

    def get_token_env(self, name: str) -> str | None:
        """获取源的 token 环境变量名，不需要 token 则返回 None。"""
        return self.SOURCES.get(name, SourceMeta(name)).token_env

    def get_timeout(self, name: str) -> int:
        """获取源的建议超时秒数。"""
        return self.SOURCES.get(name, SourceMeta(name)).default_timeout

    def check_warnings(self, sources: list[str], method: str = "") -> list[str]:
        """检查源列表的已知客观问题，返回警告字符串列表。

        只报告客观元数据问题（hanging / missing token），不包含主观可靠性评分。
        主观评分见 trust.py:check_source_warnings()。
        """
        warnings: list[str] = []
        for s in sources:
            meta = self.get_meta(s)
            if meta.is_hanging:
                warnings.append(f"{s} is known to hang in headless environments")
            if meta.token_env and not os.environ.get(meta.token_env):
                warnings.append(f"{s} requires {meta.token_env} but it is not set")
        return warnings

    def _is_missing_token(self, name: str) -> bool:
        """检查需要 token 的源是否未配置 token。"""
        meta = self.get_meta(name)
        if meta.token_env is None:
            return False
        return not bool(os.environ.get(meta.token_env))


# 模块级单例
registry = SourceRegistry()
