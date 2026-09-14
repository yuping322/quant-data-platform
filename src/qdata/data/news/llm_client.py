"""LLM 调用封装 — 从项目 .env 读取 DeepSeek 配置

API key 在 .env 中设置:
  LLM_API_KEY=sk-xxx
  LLM_BASE_URL=https://api.deepseek.com/v1
"""

from __future__ import annotations

import json
import logging
import os

logger = logging.getLogger(__name__)


def call_llm(
    system: str,
    prompt: str,
    temperature: float = 0.1,
    max_tokens: int = 512,
) -> str:
    """调用 DeepSeek LLM

    Args:
        system: system prompt
        prompt: user prompt
        temperature: 生成温度
        max_tokens: 最大 token 数

    Returns:
        LLM 返回文本
    """
    api_key = os.environ.get("LLM_API_KEY") or os.environ.get("DEEPSEEK_API_KEY")
    base_url = os.environ.get("LLM_BASE_URL") or os.environ.get(
        "DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1"
    )
    model = os.environ.get("LLM_MODEL") or os.environ.get(
        "DEEPSEEK_MODEL", "deepseek-chat"
    )
    if not api_key:
        raise RuntimeError(
            "LLM_API_KEY not found. Set LLM_API_KEY in .env"
        )

    try:
        from openai import OpenAI
    except ImportError:
        raise RuntimeError(
            "openai package not installed. "
            "Install it with: uv add openai  "
            "or: pip install openai"
        )

    client = OpenAI(api_key=api_key, base_url=base_url)
    resp = client.chat.completions.create(
        model=model,
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": prompt},
        ],
        temperature=temperature,
        max_tokens=max_tokens,
        timeout=30,
    )
    return resp.choices[0].message.content or ""


def call_llm_json(
    system: str,
    prompt: str,
    temperature: float = 0.1,
    max_tokens: int = 1024,
) -> dict | list:
    """调用 DeepSeek LLM 并解析 JSON 返回

    Returns:
        Python dict 或 list
    """
    text = call_llm(
        system=f"{system}\n只返回 JSON, 不要其他文字。",
        prompt=prompt,
        temperature=temperature,
        max_tokens=max_tokens,
    )
    # 尝试提取 JSON 块
    text = text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        text = "\n".join(line for line in lines if not line.startswith("```"))
    text = text.strip()
    if text.startswith("```"):
        text = text[3:].strip()
    return json.loads(text)
