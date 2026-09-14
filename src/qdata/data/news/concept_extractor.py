"""概念/主题提取 — LLM 发现 + 关键词匹配

流程:
  1. 手动触发 discover_concepts() → LLM 从近期新闻提取热点概念
  2. 概念列表持久化到 data_cache/market_data/concepts.json
  3. 每日 compute_concept_heat() 用关键词匹配计算概念热度
"""

from __future__ import annotations

import json
import logging
from datetime import datetime

import pandas as pd

from qdata.core.config import CACHE_DIR

logger = logging.getLogger(__name__)

CONCEPTS_FILE = CACHE_DIR / "market_data" / "concepts.json"


# ── 概念管理 ─────────────────────────────────────────────────────


def load_concepts() -> list[str]:
    """从本地加载概念列表"""
    if CONCEPTS_FILE.exists():
        try:
            data = json.loads(CONCEPTS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return data
            if isinstance(data, dict):
                return data.get("concepts", [])
        except Exception as e:
            logger.warning("load concepts failed: %s", e)
    return []


def save_concepts(concepts: list[str]):
    """持久化概念列表"""
    CONCEPTS_FILE.parent.mkdir(parents=True, exist_ok=True)
    CONCEPTS_FILE.write_text(
        json.dumps(
            {"concepts": concepts, "updated_at": datetime.now().isoformat()},
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    logger.info("saved %d concepts to %s", len(concepts), CONCEPTS_FILE)


# ── LLM 概念发现 ────────────────────────────────────────────────


def discover_concepts(news_titles: list[str] | None = None) -> list[str]:
    """LLM 从近期新闻标题中提取热点概念

    Args:
        news_titles: 新闻标题列表. None 时自动从 NewsNow 获取

    Returns:
        概念列表, 如 ["低空经济", "AI应用", "人形机器人", ...]
    """
    from .llm_client import call_llm_json

    if news_titles is None:
        news_titles = _fetch_recent_titles()

    if not news_titles:
        logger.warning("no recent news titles for concept discovery")
        return []

    titles_text = "\n".join(news_titles[:300])

    system = (
        "你是一个A股市场概念/主题提取专家。"
        "从财经新闻标题中提取当前市场最热的5-15个概念主题。"
        "概念应该是市场公认的投资主题(如'低空经济'、'AI应用'、'高股息')，"
        "不是行业分类(如'银行'、'医药')。"
    )
    prompt = (
        f"以下为近期财经新闻标题, 请提取最热的概念主题:\n\n"
        f"{titles_text}\n\n"
        f'返回 JSON 列表, 如 ["低空经济", "AI应用", "人形机器人"]'
    )

    try:
        result = call_llm_json(system, prompt)
        if isinstance(result, list):
            concepts = [str(c).strip() for c in result if c]
        else:
            logger.warning("unexpected LLM return type: %s", type(result))
            return []
        save_concepts(concepts)
        logger.info("LLM discovered %d concepts: %s", len(concepts), concepts)
        return concepts
    except Exception as e:
        logger.error("LLM concept discovery failed: %s", e)
        return []


def _fetch_recent_titles(limit: int = 300) -> list[str]:
    """获取近期新闻标题 (NewsNow 金融源 + AKShare 快讯)"""
    titles = []
    try:
        from ...data.news.news_sentiment_pipeline import NewsSentimentPipeline
        pipe = NewsSentimentPipeline()
        df = pipe._fetch_sources(limit_per_source=20)
        if df is not None and not df.empty:
            titles.extend(df["title"].dropna().tolist())
    except Exception as e:
        logger.warning("fetch from NewsNow failed: %s", e)

    try:
        from ...data import get_news_flash
        flash = get_news_flash()
        if flash is not None and not flash.empty:
            titles.extend(flash["title"].dropna().tolist())
    except Exception as e:
        logger.warning("fetch from AKShare newsflash failed: %s", e)

    return titles[:limit]


# ── 概念热度计算 ────────────────────────────────────────────────


def compute_concept_heat(
    date: str,
    concepts: list[str] | None = None,
) -> pd.DataFrame:
    """计算每日概念热度

    Args:
        date: 日期 "YYYY-MM-DD"
        concepts: 概念列表, None 时从本地加载

    Returns:
        DataFrame 列:
            concept, date, mention_count, heat_ratio,
            related_stocks, sentiment_mean
    """
    if concepts is None:
        concepts = load_concepts()
    if not concepts:
        logger.warning("no concepts available, run discover_concepts() first")
        return pd.DataFrame()

    # 获取当日新闻
    news = _fetch_daily_news(date)
    if news.empty:
        return pd.DataFrame()

    titles = news["title"].dropna().tolist()
    if not titles:
        return pd.DataFrame()

    rows = []
    for concept in concepts:
        kw_lower = concept.lower()
        matched = [t for t in titles if kw_lower in t.lower()]
        mention_count = len(matched)

        # 关联股票
        from .entity_linking import stock_name_to_code
        related = set()
        sentiments = []
        for t in matched:
            codes = stock_name_to_code(t)
            related.update(codes)
            if "sentiment_score" in news.columns:
                row = news[news["title"] == t]
                if not row.empty:
                    sentiments.append(row["sentiment_score"].iloc[0])

        rows.append({
            "concept": concept,
            "date": pd.Timestamp(date),
            "mention_count": mention_count,
            "related_stocks": list(related),
            "stock_count": len(related),
            "sentiment_mean": round(
                sum(sentiments) / len(sentiments), 4
            ) if sentiments else 0.0,
        })

    result = pd.DataFrame(rows)
    if result.empty:
        return result

    # heat_ratio: 当日提及量占所有概念的比重
    total = result["mention_count"].sum()
    if total > 0:
        result["heat_ratio"] = result["mention_count"] / total
    else:
        result["heat_ratio"] = 0.0

    return result.sort_values("mention_count", ascending=False).reset_index(drop=True)


def _fetch_daily_news(date: str) -> pd.DataFrame:
    """获取指定日期的所有新闻 (NewsNow + AKShare)"""
    all_news = []
    try:
        from ...data.news.news_sentiment_pipeline import NewsSentimentPipeline
        pipe = NewsSentimentPipeline()
        df = pipe._fetch_sources(limit_per_source=20)
        if df is not None and not df.empty:
            target = pd.Timestamp(date).normalize()
            df["_d"] = pd.to_datetime(df["pub_date"], errors="coerce").dt.tz_localize(None).dt.normalize()
            df.loc[df["_d"].isna(), "_d"] = target
            df = df[df["_d"] == target]
            if not df.empty and "sentiment_score" not in df.columns:
                from .sentiment_scorer import batch_score
                df = batch_score(df)
            all_news.append(df)
    except Exception as e:
        logger.debug("fetch NewsNow for concept heat: %s", e)

    return pd.concat(all_news, ignore_index=True) if all_news else pd.DataFrame()
