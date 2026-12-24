"""数据下载器 - 封装 AutoDataSource 执行下载计划"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from qdata.core.config import (
    ALL_SYMBOLS_FILE,
    COMMODITY_FUTURES_AKS_CODES,
    INDICES,
)
from qdata.data_download.compute_derived_columns import run as compute_derived_columns
from qdata.data_download.compute_index_valuation import (
    run as compute_index_valuation,
)
from qdata.data_download.fetcher import DataFetcher
from qdata.data_download.plans import PLANS, get_plan

logger = logging.getLogger(__name__)


class DataDownloader:
    """数据下载器，封装 AutoDataSource 执行下载计划"""

    def __init__(self):
        self._fetcher = DataFetcher()
        self._symbols: list[str] | None = None
        self._user_symbols: set[str] | None = None
        self._user_start_date: str | None = None
        self._user_end_date: str | None = None
        self._user_force: bool | None = None

    def _get_fund_codes(self) -> list[str]:
        """基金 universe（fund_list ∪ etf_list，ETF 也是基金）。"""
        from qdata.core.symbols import get_symbols_for_universe

        symbols = get_symbols_for_universe("fund")
        if symbols:
            logger.info("Loaded %d fund/ETF codes (universe='fund')", len(symbols))
        else:
            logger.warning("No fund/ETF list data — sync fund_list/etf_list first")
        return symbols

    def _get_etf_codes(self) -> list[str]:
        """ETF universe（仅 etf_list）。"""
        from qdata.core.symbols import get_symbols_for_universe

        symbols = get_symbols_for_universe("etf")
        if symbols:
            logger.info("Loaded %d ETF codes (universe='etf')", len(symbols))
        else:
            logger.warning("No ETF list data — sync etf_list first")
        return symbols

    def _get_symbols(self, symbol_filter: str | list[str] | None) -> list[str]:
        if isinstance(symbol_filter, list):
            return symbol_filter
        if self._symbols is None:
            if ALL_SYMBOLS_FILE.exists():
                self._symbols = [
                    s.strip()
                    for s in ALL_SYMBOLS_FILE.read_text().splitlines()
                    if s.strip() and not s.startswith("#")
                ]
            else:
                self._symbols = []
            logger.info("Loaded %d symbols from ALL_SYMBOLS_FILE", len(self._symbols))
        if symbol_filter == "all" or symbol_filter is None:
            return self._symbols
        if symbol_filter == "indices":
            return INDICES
        if symbol_filter == "etf_only":
            return self._get_etf_codes()
        if symbol_filter == "fund_only":
            return self._get_fund_codes()
        if symbol_filter == "commodity_futures":
            return COMMODITY_FUTURES_AKS_CODES
        return self._symbols

    def _stage_to_fetch_kwargs(
        self, stage, today: str, symbols_map: dict[str, list[str]]
    ) -> dict[str, Any]:
        """将 DownloadStage 转换为 DataFetcher.fetch 接受的参数"""
        stage_symbols = stage.symbols
        if isinstance(stage_symbols, str):
            stage_symbols = symbols_map.get(stage_symbols, self._symbols)
        # Apply user-specified override symbols
        if self._user_symbols is not None and stage_symbols is not None:
            filtered = [s for s in stage_symbols if s in self._user_symbols]
            stage_symbols = filtered

        start_date = self._user_start_date or stage.start_date
        end_date = self._user_end_date or stage.end_date or today

        # CLI --force 覆盖 stage.force；None=保留 stage 设定
        force = stage.force if self._user_force is None else self._user_force

        return {
            "symbols": stage_symbols,
            "start_date": start_date,
            "end_date": end_date,
            "tables": stage.tables,
            "force": force,
            "max_workers": stage.workers,
        }

    def download(
        self,
        plan_name: str = "all",
        dry_run: bool = False,
        symbols: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        workers: int | None = None,
        force: bool | None = None,
        tables: list[str] | None = None,
    ) -> dict[str, Any]:
        """执行下载计划

        Args:
            plan_name: 计划名称 (daily/bulk/all)
            dry_run: 是否仅预览
            symbols: 逗号分隔的股票代码，如 "000001.SZ,600519.SH"
            start_date: 开始日期 YYYY-MM-DD
            end_date: 结束日期 YYYY-MM-DD
            workers: 覆盖默认 workers 数量
            force: 覆盖 stage.force；None=保留 stage 设定，True/False=强制覆盖全部 stage

        Returns:
            下载结果统计
        """
        # Store user-specified overrides for use in _stage_to_fetch_kwargs
        self._user_symbols = (
            {s.strip() for s in symbols.split(",") if s.strip()} if symbols else None
        )
        self._user_start_date = start_date
        self._user_end_date = end_date
        self._user_force = force

        today = datetime.now().strftime("%Y-%m-%d")

        # 获取计划
        plan = get_plan(plan_name)
        if plan is None:
            available = ", ".join(PLANS.keys())
            raise ValueError(f"Unknown plan '{plan_name}'. Available: {available}")

        if dry_run:
            from .plans import preview_plan

            preview = preview_plan(plan, today)
            if self._user_symbols or self._user_start_date or self._user_end_date:
                overrides = []
                if self._user_symbols:
                    limit = min(len(self._user_symbols), 10)
                    syms_str = ", ".join(sorted(self._user_symbols)[:limit])
                    if len(self._user_symbols) > 10:
                        syms_str += f" ... ({len(self._user_symbols)} total)"
                    overrides.append(f"Symbols: {syms_str}")
                if self._user_start_date:
                    overrides.append(f"Start: {self._user_start_date}")
                if self._user_end_date:
                    overrides.append(f"End: {self._user_end_date}")
                preview += "\n  User overrides: " + "; ".join(overrides)
            print(preview)
            return {"dry_run": True, "stages": len(plan.stages)}

        # 构建 symbols 映射
        all_syms = self._get_symbols("all")
        symbols_map = {
            "all": all_syms,
            "indices": INDICES,
            "etf_only": self._get_etf_codes(),
            "fund_only": self._get_fund_codes(),
            "commodity_futures": COMMODITY_FUTURES_AKS_CODES,
        }

        logger.info("=" * 60)
        logger.info("Starting download plan: %s", plan.name)
        logger.info("Description: %s", plan.description)
        logger.info("Stages: %d", len(plan.stages))
        logger.info("=" * 60)

        results: dict[int, dict] = {}

        for i, stage in enumerate(plan.stages):
            kwargs = self._stage_to_fetch_kwargs(stage, today, symbols_map)

            if workers is not None:
                kwargs["max_workers"] = workers

            logger.info(
                "[Stage %d/%d] tables=%s, symbols=%s, dates=%s~%s",
                i + 1,
                len(plan.stages),
                kwargs["tables"],
                len(kwargs["symbols"]) if kwargs["symbols"] else "N/A",
                kwargs["start_date"],
                kwargs["end_date"],
            )

            stage_result = {"ok": [], "fail": []}
            # Skip stages where filtered symbols result in empty list
            # (e.g. user asks for stocks but stage is indices-only)
            if kwargs["symbols"] is not None and not kwargs["symbols"]:
                logger.info(
                    "  [SKIP] Stage %d/%d: no matching symbols (user filter)",
                    i + 1, len(plan.stages)
                )
                stage_result["ok"].extend(kwargs["tables"])
                results[i] = stage_result
                continue

            # Apply --tables filter from CLI
            stage_tables = kwargs["tables"]
            if tables is not None:
                stage_tables = [t for t in stage_tables if t in tables]
                if not stage_tables:
                    logger.info("  [SKIP] Stage %d/%d: no matching tables (--tables filter)", i + 1, len(plan.stages))
                    stage_result["ok"].extend(kwargs["tables"])
                    results[i] = stage_result
                    continue

            for table in stage_tables:
                try:
                    self._fetcher.fetch(
                        symbols=kwargs["symbols"],
                        start_date=kwargs["start_date"],
                        end_date=kwargs["end_date"],
                        tables=[table],
                        force=kwargs["force"],
                        max_workers=kwargs["max_workers"],
                    )
                    stage_result["ok"].append(table)
                    logger.info("  [OK] %s", table)
                except Exception as e:
                    stage_result["fail"].append({"table": table, "error": str(e)})
                    logger.error("  [FAIL] %s: %s", table, e)

            results[i] = stage_result

        total_ok = sum(len(r["ok"]) for r in results.values())
        total_fail = sum(len(r["fail"]) for r in results.values())

        logger.info("=" * 60)
        logger.info("Download complete: %d ok, %d fail", total_ok, total_fail)

        if plan.name == "daily":
            self._post_process_daily(today)

        return {
            "plan": plan.name,
            "stages": len(plan.stages),
            "ok": total_ok,
            "fail": total_fail,
            "details": results,
        }

    def _post_process_daily(self, today: str) -> None:
        """daily plan 同步后的派生计算。

        使用用户请求的日期区间而非固定 today，历史回补（--end 在过去）才会
        落在正确的分区上。
        """
        post_end = self._user_end_date or today
        post_start = self._user_start_date or post_end

        logger.info("Post-processing: computing index valuation...")
        try:
            # run() 走 tushare 直连 + 成分股聚合双路由并落盘。
            # 此前这里调的是 compute_aggregation，它只返回 DataFrame 不写入，
            # 结果被直接丢弃，index_valuation 永远不会被 daily sync 更新。
            compute_index_valuation(start=post_start, end=post_end)
        except Exception:
            logger.exception("Index valuation computation failed")

        logger.info("Post-processing: computing derived columns...")
        try:
            compute_derived_columns()
        except Exception:
            logger.exception("Derived columns computation failed")


def sync(
    plan: str = "all",
    dry_run: bool = False,
    symbols: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    workers: int | None = None,
) -> dict[str, Any]:
    """快捷函数：同步数据

    Usage:
        from qdata.data_download.downloader import sync
        result = sync("daily")           # 下载每日数据
        result = sync("bulk", workers=4)  # 下载批量数据，4并发
    """
    downloader = DataDownloader()
    return downloader.download(plan, dry_run=dry_run, symbols=symbols, start_date=start_date, end_date=end_date, workers=workers)
