"""
新闻情感 Pipeline — raw news → 股票级情感信号

流程:
  1. 从 NewsNow 拉取金融新闻
  2. 实体链接（新闻→股票）
  3. 情感评分
  4. 日频聚合
  5. 滚动标准化
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

try:
    from ..newsnow_adapter import NewsNowDataSource
except ImportError:
    try:
        from qdata.data.newsnow_adapter import NewsNowDataSource
    except ImportError:
        NewsNowDataSource = None  # type: ignore

from .entity_linking import link_news_to_stocks
from .sentiment_scorer import aggregate_daily_sentiment as _agg_daily
from .sentiment_scorer import batch_score as _batch_score

logger = logging.getLogger(__name__)


class NewsSentimentPipeline:
    """新闻情感 Pipeline

    1. 从 NewsNow 拉取金融新闻
    2. 实体链接（新闻→股票）
    3. 情感评分（支持 hybrid: LLM 为主，词典 fallback）
    4. 日频聚合
    5. 滚动标准化

    mode 参数:
      - "rule":  纯词典法（当前默认行为）
      - "llm":   纯 LLM 打分
      - "hybrid": LLM 为主，词典 fallback
    """

    def __init__(
        self,
        base_url: str = "https://newsnow.busiyi.world",
        mode: str = "rule",
    ):
        if NewsNowDataSource is None:
            raise ImportError("NewsNowDataSource not available")
        self.news_ds = NewsNowDataSource(base_url)
        self.mode = mode
        self.finance_sources = [
            "wallstreetcn-quick",
            "wallstreetcn-news",
            "wallstreetcn-hot",
            "cls-telegraph",
            "cls-depth",
            "cls-hot",
            "jin10",
            "gelonghui",
            "xueqiu-hotstock",
            "fastbull-news",
            "mktnews-flash",
        ]

    def _fetch_sources(self, limit_per_source: int = 20) -> pd.DataFrame:
        """只拉金融新闻源。"""
        all_news = []
        for sid in self.finance_sources:
            try:
                df = self.news_ds.get_news_data(sid, limit=limit_per_source)
                if not df.empty:
                    df["source_id"] = sid
                    all_news.append(df)
            except Exception as e:
                logger.warning("fetch source %s failed: %s", sid, e)
        if not all_news:
            return pd.DataFrame()
        return pd.concat(all_news, ignore_index=True)

    def fetch_and_link(self, limit_per_source: int = 20) -> pd.DataFrame:
        """拉取金融新闻 + 实体链接。

        Returns:
            DataFrame 每条新闻一行，含 symbols (List[str]) 和 symbol_str 列。
        """
        if link_news_to_stocks is None:
            raise ImportError("entity_linking module not available")
        df = self._fetch_sources(limit_per_source=limit_per_source)
        if df.empty:
            return df
        linked = link_news_to_stocks(df, source_id_col="source_id")
        # 过滤掉无匹配的新闻
        linked = linked[linked["symbols"].apply(lambda x: len(x) > 0)]
        if linked.empty:
            return pd.DataFrame()
        logger.info(
            "fetch_and_link: %d news matched to %d stock-article pairs",
            linked["id"].nunique() if "id" in linked.columns else len(linked),
            linked["symbols"].apply(len).sum(),
        )
        return linked

    def score(self, df: pd.DataFrame) -> pd.DataFrame:
        """情感评分，添加 sentiment_score 和 sentiment_magnitude 列。

        根据 mode 选择评分方式：
          - "rule":   词典法（原行为）
          - "llm":    纯 LLM 打分
          - "hybrid": LLM 为主，失败时降级到词典法
        """
        if self.mode == "rule":
            if _batch_score is None:
                raise ImportError("sentiment_scorer module not available")
            return _batch_score(df, text_column="title")

        from .scorers import NewsLLMScorer

        scorer = NewsLLMScorer(fallback_to_rule=(self.mode == "hybrid"))
        result = scorer.score_dataframe(df, text_column="title")
        result = result.rename(columns={"llm_emotional_score": "sentiment_score"})
        result["sentiment_magnitude"] = result["sentiment_score"].abs()
        return result

    @staticmethod
    def _normalize_date(ts):
        """将 pub_date 标准化为日期（去除时间部分），修复毫秒级别误解析。

        无有效日期时兜底到今天（新闻是最新拉取的）。
        """
        if pd.isna(ts):
            return pd.Timestamp.today().normalize()
        if isinstance(ts, (int, float)):
            ts = pd.to_datetime(ts, unit="s")
        if hasattr(ts, "year") and ts.year > 2100:
            try:
                val = int(ts.timestamp())
                val = val // 1000
                fixed = pd.to_datetime(val, unit="s")
                if 1970 < fixed.year < 2100:
                    return fixed.normalize()
            except (ValueError, TypeError, OverflowError):
                pass
            return pd.NaT
        try:
            return pd.to_datetime(str(ts)).normalize()
        except (ValueError, TypeError):
            return pd.NaT

    def aggregate(self, df: pd.DataFrame) -> pd.DataFrame:
        """按 (symbol, date) 聚合。

        link_news_to_stocks 用 symbol_str（逗号分隔）表示多股票，
        此处需要拆开成独立行再聚合。

        Returns:
            DataFrame 列: symbol, date, sentiment_mean, sentiment_std,
            news_volume, positive_ratio
        """
        if _agg_daily is None:
            raise ImportError("sentiment_scorer module not available")
        if df.empty or "symbols" not in df.columns:
            return pd.DataFrame()

        # 展开多股票新闻为多行
        rows = []
        for _, row in df.iterrows():
            symbols: list = row.get("symbols", []) or []
            if not symbols:
                continue
            for sym in symbols:
                r = row.to_dict()
                r["symbol_str"] = sym
                r["_date"] = self._normalize_date(r.get("pub_date"))
                rows.append(r)
        if not rows:
            return pd.DataFrame()
        exploded = pd.DataFrame(rows)
        exploded = exploded.dropna(subset=["_date"])

        agg = exploded.groupby(["symbol_str", "_date"], as_index=False).agg(
            sentiment_mean=("sentiment_score", "mean"),
            sentiment_std=("sentiment_score", "std"),
            news_volume=("sentiment_score", "count"),
            positive_ratio=(
                "sentiment_score",
                lambda x: (x > 0).sum() / max(len(x), 1),
            ),
        )
        agg["sentiment_std"] = agg["sentiment_std"].fillna(0.0)
        agg = agg.rename(columns={"symbol_str": "symbol", "_date": "date"})
        return agg

    def normalize(self, df: pd.DataFrame, window: int = 20) -> pd.DataFrame:
        """滚动 z-score 标准化，添加 sentiment_zscore 列。"""
        if df.empty:
            return df
        df = df.copy()
        df["sentiment_zscore"] = np.nan
        for symbol in df["symbol"].unique():
            mask = df["symbol"] == symbol
            series = df.loc[mask, "sentiment_mean"]
            mean_ = series.rolling(window=window, min_periods=1).mean()
            std_ = series.rolling(window=window, min_periods=1).std(ddof=0)
            df.loc[mask, "sentiment_zscore"] = (series - mean_) / std_.replace(
                0, np.nan
            )
            df.loc[mask, "sentiment_zscore"] = df.loc[mask, "sentiment_zscore"].fillna(
                0.0
            )
        return df

    def run(self, limit_per_source: int = 20) -> pd.DataFrame:
        """全流程运行。

        Returns:
            DataFrame 列:
                symbol, date, sentiment_mean, sentiment_std,
                news_volume, positive_ratio, sentiment_zscore
        """
        linked = self.fetch_and_link(limit_per_source=limit_per_source)
        if linked.empty:
            return pd.DataFrame()
        scored = self.score(linked)
        daily = self.aggregate(scored)
        if daily.empty:
            return daily
        result = self.normalize(daily, window=20)
        return result

    def run_for_date(self, date: str, limit_per_source: int = 20) -> pd.DataFrame:
        """为指定日期运行（只取该日期的新闻）。

        Args:
            date: 日期字符串 "YYYY-MM-DD"。

        Returns:
            同 run() 返回格式。
        """
        linked = self.fetch_and_link(limit_per_source=limit_per_source)
        if linked.empty:
            return pd.DataFrame()
        target = pd.Timestamp(date).normalize()
        linked["_date_filter"] = linked["pub_date"].apply(self._normalize_date)
        linked = linked[linked["_date_filter"] == target]
        if linked.empty:
            return pd.DataFrame()
        linked = linked.drop(columns=["_date_filter"])

        scored = self.score(linked)
        daily = self.aggregate(scored)
        if daily.empty:
            return daily
        result = self.normalize(daily, window=20)
        return result


def get_daily_news_sentiment(
    date: str | None = None,
    base_url: str = "https://newsnow.busiyi.world",
    mode: str = "rule",
) -> pd.DataFrame:
    """获取指定日期的每日新闻情感数据。

    Args:
        date: 日期字符串 "YYYY-MM-DD"。为 None 时使用今天。
        base_url: NewsNow 服务地址。
        mode: 评分模式 — "rule"(词典), "llm"(纯LLM), "hybrid"(LLM+词典fallback)

    Returns:
        DataFrame 列:
            symbol, date, sentiment_mean, sentiment_std,
            news_volume, positive_ratio, sentiment_zscore
    """
    if date is None:
        date = pd.Timestamp("today").strftime("%Y-%m-%d")
    try:
        pipeline = NewsSentimentPipeline(base_url=base_url, mode=mode)
        return pipeline.run_for_date(date, limit_per_source=30)
    except Exception as e:
        logger.error("get_daily_news_sentiment failed: %s", e)
        return pd.DataFrame()
