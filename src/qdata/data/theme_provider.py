"""主题本地数据提供者 — 从 parquet 缓存 + JSON 文件加载主题定义。

实现 ThemeMixin 接口，作为 AutoDataSource 的 theme_local 源。
数据来源：
  data_cache/themes/themes.parquet（缓存）→ theme_definitions.json（原始定义）
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any, ClassVar

from ..core.config import THEME_DATA_DIR

logger = logging.getLogger(__name__)


def _is_valid_symbols(symbols: str | list | None) -> list[str]:
    """Parse and validate symbol string/list - handles NaN, empty, etc."""
    if symbols is None:
        return []
    if isinstance(symbols, list):
        return [s for s in symbols if s and str(s).strip() and str(s).lower() != 'nan']
    if isinstance(symbols, str):
        parts = symbols.split(',')
        return [s for s in parts if s and s.strip() and s.lower() != 'nan']
    return []


class ThemeLocalProvider:
    """主题本地提供者 — 从 parquet 缓存 + JSON 文件缓存加载主题定义。

    提供方法:
        get_themes()        -> list[dict]
        get_theme_baskets() -> dict[str, list[str]]
        resolve_symbol_themes(symbol) -> list[str]
    """

    _instance: ClassVar[ThemeLocalProvider | None] = None
    _themes: list[dict] | None = None
    _baskets: dict[str, list[str]] | None = None
    _symbol_to_themes: dict[str, list[str]] | None = None

    def __new__(cls) -> ThemeLocalProvider:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self) -> None:
        if self._themes is not None:
            return
        self._load()

    def _load(self) -> None:
        """从 parquet 缓存 + JSON 文件加载所有主题"""
        themes: list[dict] = []
        baskets: dict[str, list[str]] = {}
        symbol_to_themes: dict[str, list[str]] = {}
        skipped_empty = 0

        # 1. 优先从 parquet 缓存加载（比 JSON 解析快 10x）
        parquet_file = THEME_DATA_DIR / "themes.parquet"
        if parquet_file.exists():
            try:
                import pandas as pd
                df = pd.read_parquet(parquet_file)
                for _, row in df.iterrows():
                    name = row["name"]
                    symbols_str = row.get("symbols", "")
                    symbols = _is_valid_symbols(symbols_str)
                    if len(symbols) == 0:
                        skipped_empty += 1
                        logger.debug("Skipping theme '%s' with zero valid symbols", name)
                        continue
                    entry = {
                        "name": name,
                        "symbols": symbols,
                        "description": row.get("description", ""),
                        "keywords": (row.get("keywords", "").split(",")
                                     if row.get("keywords", "") and row["keywords"] != "nan"
                                     else []),
                        "source": row.get("source", "cache"),
                    }
                    themes.append(entry)
                    baskets[name] = list(symbols)
                    for sym in symbols:
                        symbol_to_themes.setdefault(sym, []).append(name)
                self._themes = themes
                self._baskets = baskets
                self._symbol_to_themes = symbol_to_themes
                self._add_concept_themes()
                logger.info(
                    "ThemeLocalProvider: %d themes (%d skipped empty) from parquet + concepts (%d unique symbols)",
                    len(self._themes), skipped_empty, len(self._symbol_to_themes),
                )
                return
            except Exception as e:
                logger.warning("Failed to load themes from parquet: %s", e)

        # 2. 从 JSON 文件加载（无缓存时）
        theme_file = THEME_DATA_DIR / "theme_definitions.json"
        if theme_file.exists():
            try:
                with open(theme_file) as f:
                    json_themes = json.load(f)
                for item in json_themes:
                    raw_symbols = item.get("symbols", [])
                    symbols = _is_valid_symbols(raw_symbols)
                    if len(symbols) == 0:
                        skipped_empty += 1
                        logger.debug(
                            "Skipping theme '%s' from JSON with zero valid symbols",
                            item.get("name", "UNKNOWN"),
                        )
                        continue
                    name = item["name"]
                    entry = {
                        "name": name,
                        "symbols": symbols,
                        "description": item.get("description", ""),
                        "keywords": item.get("keywords", []),
                        "source": item.get("source", "json_file"),
                    }
                    themes.append(entry)
                    baskets[name] = list(symbols)
                    for sym in symbols:
                        symbol_to_themes.setdefault(sym, []).append(name)
            except Exception as e:
                logger.warning("Failed to load theme definitions: %s", e)
        else:
            logger.info("theme_definitions.json not found at %s", theme_file)

        self._themes = themes
        self._baskets = baskets
        self._symbol_to_themes = symbol_to_themes

        # 2.5 集成概念板块数据
        self._add_concept_themes()

        # 3. 写入 parquet 缓存供下次加速
        if theme_file.exists():
            try:
                import pandas as pd
                rows = []
                for t in themes:
                    rows.append({
                        "name": t["name"],
                        "symbols": ",".join(t.get("symbols", [])),
                        "description": t.get("description", ""),
                        "keywords": ",".join(t.get("keywords", [])),
                        "source": t.get("source", "json_file"),
                    })
                if not rows:
                    return
                df = pd.DataFrame(rows)
                parquet_file.parent.mkdir(parents=True, exist_ok=True)
                from qdata.core.store.normalize import normalize_for_storage
                normalized = normalize_for_storage(df)
                tmp_path = str(parquet_file) + ".tmp." + __import__("uuid").uuid4().hex
                normalized.to_parquet(tmp_path, index=False)
                os.replace(tmp_path, parquet_file)
                logger.info("ThemeLocalProvider: cached %d themes to parquet", len(themes))
            except Exception as e:
                logger.warning("Failed to write themes parquet cache: %s", e)

        logger.info(
            "ThemeLocalProvider: loaded %d themes, %d unique symbols",
            len(themes), len(symbol_to_themes),
        )

    def _add_concept_themes(self) -> None:
        """集成拼音概念板块数据到主题注册表。

        从 concept_loader 加载 30+ 概念板块成分股，
        合并到 self._themes / self._baskets / self._symbol_to_themes。
        已有主题会合并股票（优先采用概念版的更大集合）。
        """
        try:
            from .concept_loader import load_concept_board_mapping
            concepts = load_concept_board_mapping()
        except ImportError:
            logger.debug("concept_loader not available, skipping concept themes")
            return
        except Exception as e:
            logger.warning("Failed to load concept board mapping: %s", e)
            return

        if not concepts:
            return

        added = 0
        for concept_name, symbols in sorted(concepts.items()):
            if not symbols:
                continue

            # 检查是否已存在同名主题
            if concept_name in self._baskets:
                # 合并: 只添加新的股票
                existing_syms = set(self._baskets[concept_name])
                new_syms = [s for s in symbols if s not in existing_syms]
                if not new_syms:
                    continue
                self._baskets[concept_name].extend(new_syms)
                for sym in new_syms:
                    self._symbol_to_themes.setdefault(sym, []).append(concept_name)
                # Update existing entry in themes list
                for t in self._themes:
                    if t["name"] == concept_name:
                        t["symbols"] = self._baskets[concept_name]
                        t["source"] = t.get("source", "json_file") + "+concept"
                        break
                logger.debug("Concept '%s': merged %d stocks (total: %d)",
                            concept_name, len(new_syms), len(self._baskets[concept_name]))
            else:
                # 新增主题
                entry = {
                    "name": concept_name,
                    "symbols": list(symbols),
                    "description": f"概念板块: {concept_name}",
                    "keywords": [],
                    "source": "concept_loader",
                }
                self._themes.append(entry)
                self._baskets[concept_name] = list(symbols)
                for sym in symbols:
                    self._symbol_to_themes.setdefault(sym, []).append(concept_name)
                added += 1

        if added > 0 or any(cn in self._baskets for cn in concepts):
            logger.info(
                "ThemeLocalProvider: added %d new concept themes, merged into %d existing, total now %d themes",
                added,
                sum(1 for cn in concepts if cn in self._baskets),
                len(self._themes),
            )


    def get_themes(self) -> list[dict]:
        """获取全部主题定义列表"""
        if self._themes is None:
            self._load()
        return list(self._themes) if self._themes else []

    def get_theme_baskets(self) -> dict[str, list[str]]:
        """获取所有主题篮子映射"""
        if self._baskets is None:
            self._load()
        return dict(self._baskets) if self._baskets else {}

    def resolve_symbol_themes(self, symbol: str) -> list[str]:
        """获取股票所属的所有主题"""
        if self._symbol_to_themes is None:
            self._load()
        result = (self._symbol_to_themes or {}).get(symbol, [])
        return list(result)

    # ── Facade：core → data 拆分（2026-07-31）──
    # 原 core/theme_config.py 的 ThemeRegistry 在关键字匹配规则里直接
    # `from qdata.data.abstract_data_source import DataSourceContext`
    # 调用行业分类，构成 core → data 反向依赖。把 DataSourceContext 调用封装到
    # ThemeLocalProvider 后，core 层只用 provider 接口即可。

    def is_data_source_available(self) -> bool:
        """检查数据源能否提供行业分类（用于关键字规则匹配主题）。

        若 DataSourceContext 不可用或当前数据源没有 get_industry_classification，
        则返回 False（core 层应放弃关键字匹配规则）。
        """
        try:
            from .abstract_data_source import DataSourceContext
            ds = DataSourceContext.get_data_source()
            return hasattr(ds, "get_industry_classification")
        except Exception:
            return False

    def resolve_by_keyword(
        self, symbol: str, themes: list[tuple[str, list[str]]]
    ) -> list[str]:
        """通过关键字 + 行业分类匹配 symbol 所属的主题。

        Args:
            symbol: 股票代码（如 "000001.SZ"）
            themes: (theme_name, keywords) 元组列表，由 core 层 ThemeRegistry 提供
                    —— provider 不感知 Theme 对象（避免 core↔data 类型耦合）。

        Returns:
            匹配到的 theme_name 列表（保序）。DataSourceContext 抛异常或
            缺少 get_industry_classification 时返回空列表，调用方据此跳过规则匹配。
        """
        try:
            from .abstract_data_source import DataSourceContext
            ds = DataSourceContext.get_data_source()
            industry = ds.get_industry_classification(symbol)
            industry_name = (industry or "").lower() if industry else ""
            stock_name = (
                ds.get_stock_name(symbol).lower()
                if hasattr(ds, "get_stock_name")
                else ""
            )
        except Exception:
            return []

        matched = []
        for theme_name, keywords in themes:
            for kw in keywords:
                if kw.lower() in industry_name or kw.lower() in stock_name:
                    matched.append(theme_name)
                    break
        return matched
