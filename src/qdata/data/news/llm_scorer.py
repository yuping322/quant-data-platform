"""
LLM 情感评分基类 — 结构化多维信号输出

继承现有的 SentimentScorer ABC，新增:
  - score_detailed(): 返回 {emotional_score, event_type, magnitude, urgency, confidence}
  - 批处理 + LRU 缓存
  - 词典法 fallback

所有领域具体实现继承此类。
"""

from __future__ import annotations

import functools
import hashlib
import logging
from abc import abstractmethod
from typing import TYPE_CHECKING

from qdata.data.news.llm_client import call_llm_json
from qdata.data.news.sentiment_scorer import SentimentScorer, score_sentiment

if TYPE_CHECKING:
    import pandas as pd

logger = logging.getLogger(__name__)


class LLMDetailedScore(dict):
    """LLM 多维情感评分结果

    Fields:
        emotional_score: float  -1.0 ~ 1.0，与旧接口兼容
        event_type: str          事件类型标签
        magnitude: str           影响程度 low/medium/high/critical
        urgency: str             紧迫性 low/medium/high
        confidence: float        模型置信度 0.0 ~ 1.0
        reasoning: str           简短解释
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.setdefault("emotional_score", 0.0)
        self.setdefault("event_type", "")
        self.setdefault("magnitude", "low")
        self.setdefault("urgency", "low")
        self.setdefault("confidence", 0.0)
        self.setdefault("reasoning", "")
        self.setdefault("is_fallback", False)

    @property
    def emotional_score(self) -> float:
        return float(self.get("emotional_score", 0.0))

    @property
    def event_type(self) -> str:
        return str(self.get("event_type", ""))

    @property
    def magnitude(self) -> str:
        return str(self.get("magnitude", "low"))

    @property
    def urgency(self) -> str:
        return str(self.get("urgency", "low"))

    @property
    def confidence(self) -> float:
        return float(self.get("confidence", 0.0))

    @property
    def reasoning(self) -> str:
        return str(self.get("reasoning", ""))

    @property
    def is_fallback(self) -> bool:
        return bool(self.get("is_fallback", False))


class LLMScorer(SentimentScorer):
    """LLM 驱动的多维情感评分基类

    用法:
        scorer = QALLMScorer()
        score = scorer.score("您好，请问公司业务进展如何？")
        detail = scorer.score_detailed("您好，请问公司业务进展如何？")
        scores = scorer.score_batch([...])
    """

    # 子类覆写
    SYSTEM_PROMPT: str = ""
    CACHE_SIZE: int = 10000
    # prompt 内容变更时子类升版本号；用于缓存 key（见 factors/llm_factors.py），
    # 保证 prompt 一改就视为全新打分，不会被旧版本的缓存污染
    PROMPT_VERSION: str = "v1"

    def __init__(self, fallback_to_rule: bool = True):
        self.fallback_to_rule = fallback_to_rule

    @abstractmethod
    def _build_prompt(self, text: str, context: dict | None = None) -> str:
        """构建领域特定的 user prompt"""

    @abstractmethod
    def _parse_response(self, raw: dict, text: str) -> LLMDetailedScore:
        """解析 LLM JSON 返回为 LLMDetailedScore"""

    def score_detailed(
        self, text: str, context: dict | None = None
    ) -> LLMDetailedScore:
        if not text and not context:
            return LLMDetailedScore()

        effective_text = text or "(无标题)"
        try:
            prompt = self._build_prompt(effective_text, context)
            raw = call_llm_json(self.SYSTEM_PROMPT, prompt, temperature=0.05)
            if isinstance(raw, dict):
                return self._parse_response(raw, text)
            logger.warning("LLM returned non-dict: %s", type(raw))
        except Exception as e:
            logger.debug("LLM score_detailed failed: %s", e)

        if self.fallback_to_rule:
            rule_score = score_sentiment(effective_text)
            return LLMDetailedScore({
                "emotional_score": rule_score,
                "confidence": 0.3,
                "reasoning": "LLM fallback to rule",
                "is_fallback": True,
            })
        return LLMDetailedScore({"is_fallback": True})

    def score(self, text: str) -> float:
        return self.score_detailed(text)["emotional_score"]

    def score_batch(self, texts: list[str]) -> list[float]:
        return [self.score(t) for t in texts]

    def score_batch_detailed(
        self,
        texts: list[str],
        batch_size: int = 20,
        contexts: list[dict] | None = None,
    ) -> list[LLMDetailedScore]:
        results: list[LLMDetailedScore] = []
        for i in range(0, len(texts), batch_size):
            batch_texts = texts[i : i + batch_size]
            batch_ctx = contexts[i : i + batch_size] if contexts else None

            ctx_inputs = [{"text": t, "ctx": (batch_ctx[j] if batch_ctx else None)} for j, t in enumerate(batch_texts)]

            batch_prompt = self._build_batch_prompt(ctx_inputs)
            try:
                raw_list = call_llm_json(self.SYSTEM_PROMPT, batch_prompt, temperature=0.05, max_tokens=4096)
                if isinstance(raw_list, list):
                    for j, item in enumerate(raw_list):
                        if isinstance(item, dict):
                            results.append(self._parse_response(item, batch_texts[j]))
                        else:
                            results.append(self._fallback(batch_texts[j]))
                else:
                    results.extend(self._fallback_all(batch_texts))
            except Exception as e:
                logger.warning("batch LLM call failed: %s", e)
                results.extend(self._fallback_all(batch_texts))
        return results

    def _build_batch_prompt(self, items: list[dict]) -> str:
        texts = [item["text"] for item in items]
        lines = "\n".join(f"[{i}] {t}" for i, t in enumerate(texts))
        return f"逐条分析以下{len(texts)}条文本的情感:\n\n{lines}\n\n返回 JSON 列表，每个元素与输入一一对应。"

    def _fallback(self, text: str) -> LLMDetailedScore:
        if self.fallback_to_rule:
            rule_score = score_sentiment(text)
            return LLMDetailedScore({
                "emotional_score": rule_score,
                "confidence": 0.3,
                "reasoning": "fallback",
                "is_fallback": True,
            })
        return LLMDetailedScore({"is_fallback": True})

    def _fallback_all(self, texts: list[str]) -> list[LLMDetailedScore]:
        return [self._fallback(t) for t in texts]

    # ── DataFrame 级接口 ────────────────────────────────────────

    def score_dataframe(
        self,
        df: pd.DataFrame,
        text_column: str = "title",
        context_columns: list[str] | None = None,
    ) -> pd.DataFrame:
        result = df.copy()
        texts = result[text_column].fillna("").tolist()
        contexts = None
        if context_columns:
            contexts = [
                {col: row.get(col, "") for col in context_columns}
                for _, row in df.iterrows()
            ]
        details = self.score_batch_detailed(texts, contexts=contexts)
        result["llm_emotional_score"] = [d.get("emotional_score", 0.0) for d in details]
        result["llm_event_type"] = [d.get("event_type", "") for d in details]
        result["llm_magnitude"] = [d.get("magnitude", "low") for d in details]
        result["llm_urgency"] = [d.get("urgency", "low") for d in details]
        result["llm_confidence"] = [d.get("confidence", 0.0) for d in details]
        result["llm_reasoning"] = [d.get("reasoning", "") for d in details]
        result["llm_is_fallback"] = [d.get("is_fallback", False) for d in details]
        result["llm_prompt_version"] = self.PROMPT_VERSION
        return result


def _text_hash(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()[:12]


def lru_cache_llm(maxsize: int = 10000):
    """LRU 缓存装饰器，避免重复调用 LLM"""
    return functools.lru_cache(maxsize=maxsize)
