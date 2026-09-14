"""
互动易 LLM 打分器

评估董秘/管理层对投资者问题的回答质量：
  - emotional_score: 回答积极性/友好度 [-1, 1]
  - event_type: 回答风格标签 informative/evasive/defensive/positive/negative
  - evasion_score: 回避程度 [0, 1]，0=正面回答，1=完全回避
  - magnitude: 信息含量 low/medium/high
  - urgency: 对问题的重视程度 low/medium/high
  - confidence: 模型置信度
"""

from __future__ import annotations

import logging

from qdata.data.news.llm_scorer import LLMDetailedScore, LLMScorer

logger = logging.getLogger(__name__)


class QALLMScorer(LLMScorer):
    """互动问答 LLM 打分器"""

    PROMPT_VERSION: str = "qa_v1"

    SYSTEM_PROMPT: str = (
        "你是一个中国A股互动易问答分析专家。"
        "分析投资者问题和董秘回答，从以下维度评分：\n"
        "1. emotional_score (-1.0 ~ 1.0): 回答的积极程度。正面回应、态度好为正值；"
        "态度差、敷衍为负值；中性为0\n"
        "2. event_type: 回答类型 — informative(有信息量的回答)、"
        "evasive(回避模糊)、defensive(防御性)、positive(积极配合)、negative(消极应付)\n"
        "3. evasion_score (0.0 ~ 1.0): 回避程度。0=正面回答问题，"
        "1=完全回避/答非所问\n"
        "4. magnitude: 信息含量 — low/medium/high\n"
        "5. urgency: 对问题的重视程度 — low/medium/high\n"
        "6. confidence (0.0 ~ 1.0): 你的判断置信度\n"
        "7. reasoning: 一句话解释判断理由\n\n"
        "只返回JSON，不要其他文字。"
    )

    def _build_prompt(self, text: str, context: dict | None = None) -> str:
        question = (context or {}).get("question", "")
        if question:
            return f"投资者提问：{question}\n\n董秘回答：{text}\n\n请评价该回答的质量和态度。"
        return f"董秘回答：{text}\n\n请评价该回答的质量和态度。"

    def _parse_response(self, raw: dict, text: str) -> LLMDetailedScore:
        return LLMDetailedScore({
            "emotional_score": float(raw.get("emotional_score", 0.0)),
            "event_type": str(raw.get("event_type", "")),
            "evasion_score": float(raw.get("evasion_score", 0.0)),
            "magnitude": str(raw.get("magnitude", "low")),
            "urgency": str(raw.get("urgency", "low")),
            "confidence": float(raw.get("confidence", 0.0)),
            "reasoning": str(raw.get("reasoning", "")),
        })

    def _build_batch_prompt(self, items: list[dict]) -> str:
        lines = []
        for i, item in enumerate(items):
            q = (item.get("ctx") or {}).get("question", "")
            a = item["text"]
            if q:
                lines.append(f"[{i}] 问题：{q}\n    回答：{a}")
            else:
                lines.append(f"[{i}] 回答：{a}")
        return (
            f"逐条分析以下{len(lines)}条互动易问答:\n\n"
            + "\n\n".join(lines)
            + "\n\n返回 JSON 列表，每个元素: "
            + '{"emotional_score":float,"event_type":str,"evasion_score":float,'
            + '"magnitude":str,"urgency":str,"confidence":float,"reasoning":str}'
        )
