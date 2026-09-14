"""
NewsNow 数据源适配器

从 newsnow.busiyi.world 获取聚合新闻数据（知乎、微博、财联社、华尔街见闻等）。
基于新闻分类（tech / finance / china / world）和类型（hottest / realtime）。

API 端点参考:
  GET /api/latest         健康检查
  GET /api/s?id={sid}     获取指定新闻源条目（返回 items 数组，上限 30 条）

开发环境: http://localhost:3000
生产环境: https://newsnow.busiyi.world
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

import pandas as pd
import requests

from ._registry import SourceBinding, SourceSpec
from .abstract_data_source import NewsMixin

logger = logging.getLogger(__name__)

_SOURCES_JSON_PATH = os.path.join(os.path.dirname(__file__), "news", "sources.json")

_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


class NewsNowDataSource(NewsMixin):
    """NewsNow 新闻数据源适配器

    封装 newsnow 项目的三个有用端点，返回 pandas DataFrame。
    新闻源配置本地读取 sources.json，不依赖额外的 API。
    """

    def __init__(self, base_url: str = "https://newsnow.busiyi.world"):
        self.base_url = base_url.rstrip("/")
        self._sources_cache: pd.DataFrame | None = None
        self._raw_config: dict[str, Any] | None = None

    # ── 健康检查 ──────────────────────────────────────────────────────

    def is_available(self) -> bool:
        """通过 /api/latest 端点检查服务是否可用"""
        try:
            resp = requests.get(
                f"{self.base_url}/api/latest",
                headers={"User-Agent": _BROWSER_UA},
                timeout=5,
            )
            return resp.status_code == 200 and "v" in resp.json()
        except Exception:
            return False

    # ── 新闻源列表 ─────────────────────────────────────────────────────

    def _load_raw_config(self) -> dict[str, Any]:
        if self._raw_config is not None:
            return self._raw_config
        with open(_SOURCES_JSON_PATH, encoding="utf-8") as f:
            self._raw_config = json.load(f)
        return self._raw_config

    def _is_disabled(self, cfg: dict) -> bool:
        disable = cfg.get("disable")
        return disable is True or disable == "cf"

    def get_news_sources(self) -> pd.DataFrame:
        """从本地 sources.json 读取所有可用新闻源（跳过 redirect 别名和已禁用源）

        Returns:
            DataFrame 列:
                source_id, name, column, type, interval, home, title, desc
        """
        if self._sources_cache is not None:
            return self._sources_cache

        raw = self._load_raw_config()
        rows = []
        for sid, cfg in raw.items():
            if cfg.get("redirect"):
                continue
            if self._is_disabled(cfg):
                continue
            rows.append(
                {
                    "source_id": sid,
                    "name": cfg.get("name", sid),
                    "column": cfg.get("column", "china"),
                    "type": cfg.get("type", ""),
                    "interval": cfg.get("interval", 600000),
                    "home": cfg.get("home", ""),
                    "title": cfg.get("title", ""),
                    "desc": cfg.get("desc", ""),
                }
            )
        self._sources_cache = pd.DataFrame(rows)
        return self._sources_cache

    # ── 单源新闻数据 ──────────────────────────────────────────────────

    def get_news_data(self, source_id: str, limit: int = 30) -> pd.DataFrame:
        """获取指定新闻源的最新条目

        Args:
            source_id: 新闻源 ID（zhihu / weibo / wallstreetcn-quick ...）
            limit: 返回条数上限（服务端硬上限 30，此值仅作本地截断）

        Returns:
            DataFrame 列:
                id, title, url, mobile_url, pub_date, extra
            API 不可用或返回错误时返回空 DataFrame。
        """
        # 处理 redirect —— 先查 sources.json
        raw = self._load_raw_config()
        resolved = source_id
        while True:
            cfg = raw.get(resolved)
            if cfg is None:
                break
            redirect = cfg.get("redirect")
            if redirect:
                resolved = redirect
            else:
                break

        try:
            resp = requests.get(
                f"{self.base_url}/api/s",
                params={"id": resolved},
                headers={"User-Agent": _BROWSER_UA},
                timeout=15,
            )
            if resp.status_code != 200:
                logger.warning(
                    "newsnow API returned %s for id=%s", resp.status_code, resolved
                )
                return pd.DataFrame()

            payload = resp.json()
            items = payload.get("items", [])
            if not items:
                return pd.DataFrame()

            records = []
            for item in items[:limit]:
                pub_date = item.get("pubDate")
                if pub_date is not None:
                    try:
                        pub_date = pd.to_datetime(int(pub_date), unit="s")
                    except (ValueError, TypeError):
                        try:
                            pub_date = pd.to_datetime(str(pub_date))
                        except (ValueError, TypeError):
                            pub_date = pd.NaT

                records.append(
                    {
                        "id": str(item.get("id", "")),
                        "title": item.get("title", ""),
                        "url": item.get("url", ""),
                        "mobile_url": item.get("mobileUrl", ""),
                        "pub_date": pub_date,
                        "extra": json.dumps(item.get("extra", {}), ensure_ascii=False),
                    }
                )

            return pd.DataFrame(records)

        except Exception as e:
            logger.error("Error fetching news id=%s: %s", source_id, e)
            return pd.DataFrame()

    # ── 全源聚合 ──────────────────────────────────────────────────────

    def get_all_news(self, limit_per_source: int = 20) -> pd.DataFrame:
        """遍历所有新闻源，汇总数据"""
        sources_df = self.get_news_sources()
        if sources_df.empty:
            return pd.DataFrame()

        all_news = []
        for _, row in sources_df.iterrows():
            sid = row["source_id"]
            news_df = self.get_news_data(sid, limit=limit_per_source)
            if not news_df.empty:
                news_df["source_id"] = sid
                news_df["source_name"] = row["name"]
                news_df["column"] = row["column"]
                all_news.append(news_df)

        if all_news:
            return pd.concat(all_news, ignore_index=True)
        return pd.DataFrame()


def create_newsnow_data_source(
    base_url: str = "https://newsnow.busiyi.world",
) -> NewsNowDataSource:
    """
    创建 NewsNow 数据源实例

    Usage:
        from qdata.data.newsnow_adapter import create_newsnow_data_source
        ds = create_newsnow_data_source("http://localhost:3000")
        sources = ds.get_news_sources()
        news = ds.get_news_data("zhihu", limit=10)
    """
    return NewsNowDataSource(base_url)


SOURCE_SPEC = SourceSpec(
    name="newsnow",
    adapter_type=NewsNowDataSource,
    bindings=(
        SourceBinding(contract="get_news_data", priority=0),
        SourceBinding(contract="news_sources", priority=0, method="get_news_sources"),
    ),
)


def create_source() -> NewsNowDataSource:
    import os

    newsnow_url = os.environ.get("NEWSNOW_BASE_URL", "http://localhost:3000")
    return NewsNowDataSource(base_url=newsnow_url)
