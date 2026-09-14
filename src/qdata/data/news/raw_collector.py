"""原始新闻事件采集器 — akshare/tushare 快讯与政策新闻按到达时间落盘

数据源（按优先级）:
    akshare get_news_flash()   五源快讯: cls/em/sina/futu/ths（无需 token）
    tushare get_news_flash()   pro.news（需高积分 token，无权限时静默跳过）
    tushare get_policy_news()  pro.npr 政策新闻（同上）

NewsNow 不在采集范围内（实测非股票相关内容占比高）。

存储: news_raw 表（schemas/news_event.py），
      data_cache/market_data/daily/news_raw/date=YYYY-MM-DD/data.parquet
去重: content_hash 主键；轮询前读近 2 日已存 hash 过滤，避免重复写入。
"""

from __future__ import annotations

import hashlib
import logging
import re
from datetime import datetime, timedelta, timezone

import pandas as pd

from qdata.core.config import CACHE_DIR
from qdata.schemas import TABLES
from qdata.core.store import StoreManager

logger = logging.getLogger(__name__)

_SH_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
_PUNCT_RE = re.compile(r"[\s\W_]+", flags=re.UNICODE)

_COLUMNS = [
    "date",
    "content_hash",
    "cluster_id",
    "source_id",
    "source",
    "title",
    "content",
    "url",
    "pub_ts",
    "first_seen_at",
]


def _norm_title(title: str) -> str:
    """标题归一化：去空白/标点、小写 — 用于跨源聚类"""
    return _PUNCT_RE.sub("", str(title)).lower()


def _md5(s: str) -> str:
    return hashlib.md5(s.encode("utf-8")).hexdigest()


class RawNewsCollector:
    """akshare + tushare 双源快讯采集器"""

    def __init__(
        self, ak_sources: list[str] | None = None, *, use_tushare: bool = True
    ):
        self.ak_sources = ak_sources or ["cls", "em", "sina", "futu", "ths"]
        self.use_tushare = use_tushare
        self._manager = StoreManager(
            str(CACHE_DIR / "market_data"), table_registry=TABLES
        )

    # ── 各源拉取，统一为公共列形态 ────────────────────────────────

    def _fetch_ak_flash(self) -> pd.DataFrame:
        try:
            from qdata.data.akshare_adapter import AKShareDataSource

            ds = AKShareDataSource()
            df = ds.get_news_flash(sources=self.ak_sources)
            if df is None or df.empty:
                return pd.DataFrame()
            pub_ts = df["pub_time"] if "pub_time" in df.columns else None
            if pub_ts is None:
                pub_ts = df.get("pub_date")
            elif "pub_date" in df.columns:
                pub_ts = pub_ts.fillna(df["pub_date"])
            return pd.DataFrame(
                {
                    "source_id": df["source_id"].astype(str),
                    "source": df.get("source", df["source_id"]).astype(str),
                    "title": df.get("title", "").astype(str).str.strip(),
                    "content": df.get("content", "").astype(str),
                    "url": df.get("url", "").astype(str) if "url" in df.columns else "",
                    "pub_ts": pd.to_datetime(pub_ts, errors="coerce"),
                }
            )
        except Exception as e:
            logger.warning("akshare news_flash fetch failed: %s", e)
            return pd.DataFrame()

    def _fetch_ts_flash(self) -> pd.DataFrame:
        try:
            from qdata.data.tushare_adapter import TushareDataSource

            ds = TushareDataSource()
            today = datetime.now(_SH_TZ).strftime("%Y-%m-%d")
            df = ds.get_news_flash(start_date=today, end_date=today, sources=["cls"])
            if df is None or df.empty:
                return pd.DataFrame()
            return pd.DataFrame(
                {
                    "source_id": "ts_" + df["source_id"].astype(str),
                    "source": "tushare快讯",
                    "title": df["title"].astype(str).str.strip(),
                    "content": df.get("content", "").astype(str)
                    if "content" in df.columns
                    else "",
                    "url": "",
                    "pub_ts": pd.to_datetime(df.get("pub_time"), errors="coerce"),
                }
            )
        except Exception as e:
            logger.debug("tushare news_flash unavailable: %s", e)
            return pd.DataFrame()

    def _fetch_ts_policy(self) -> pd.DataFrame:
        try:
            from qdata.data.tushare_adapter import TushareDataSource

            ds = TushareDataSource()
            today = datetime.now(_SH_TZ).strftime("%Y-%m-%d")
            df = ds.get_policy_news(start_date=today, end_date=today)
            if df is None or df.empty:
                return pd.DataFrame()
            return pd.DataFrame(
                {
                    "source_id": "ts_npr",
                    "source": df.get("org", "政策新闻").astype(str)
                    if "org" in df.columns
                    else "政策新闻",
                    "title": df["title"].astype(str).str.strip(),
                    "content": "",
                    "url": df.get("url", "").astype(str) if "url" in df.columns else "",
                    "pub_ts": pd.to_datetime(df.get("pub_date"), errors="coerce"),
                }
            )
        except Exception as e:
            logger.debug("tushare policy_news unavailable: %s", e)
            return pd.DataFrame()

    # ── 主入口 ─────────────────────────────────────────────────────

    def poll_once(self, *, with_policy: bool = False) -> int:
        """拉一轮全部源，落盘新条目，返回新增条数"""
        frames = [self._fetch_ak_flash()]
        if self.use_tushare:
            frames.append(self._fetch_ts_flash())
            if with_policy:
                frames.append(self._fetch_ts_policy())
        frames = [f for f in frames if f is not None and not f.empty]
        if not frames:
            return 0
        raw = pd.concat(frames, ignore_index=True)

        raw = raw[raw["title"].str.len() > 4].copy()
        if raw.empty:
            return 0

        now = datetime.now(_SH_TZ)
        raw["title_norm"] = raw["title"].map(_norm_title)
        raw["content_hash"] = (raw["source_id"] + "|" + raw["title_norm"]).map(_md5)
        raw["cluster_id"] = raw["title_norm"].map(_md5)
        raw["first_seen_at"] = pd.Timestamp(now.replace(tzinfo=None))
        raw["date"] = now.date()
        raw = raw.drop_duplicates("content_hash").drop(columns=["title_norm"])

        seen = self._load_recent_hashes(now)
        fresh = raw[~raw["content_hash"].isin(seen)]
        if fresh.empty:
            return 0

        fresh = fresh[_COLUMNS].copy()
        day_str = str(now.date())
        self._manager.upsert_write("news_raw", fresh, partition_value=day_str)
        logger.info("news_raw poll: +%d new items (date=%s)", len(fresh), day_str)
        return len(fresh)

    def _load_recent_hashes(self, now: datetime, days: int = 2) -> set[str]:
        """读近 N 日已存 content_hash，用于本轮去重预过滤（真正的唯一性由存储层主键保证）"""
        from qdata.data.storage import StorageDataSource

        ds = StorageDataSource()
        start = (now.date() - timedelta(days=days - 1)).isoformat()
        end = now.date().isoformat()
        try:
            existing = ds.get_news_raw(start_date=start, end_date=end)
        except Exception as e:
            logger.warning("load_recent_hashes failed: %s", e)
            return set()
        if existing is None or existing.empty or "content_hash" not in existing.columns:
            return set()
        return set(existing["content_hash"])
