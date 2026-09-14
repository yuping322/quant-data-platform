"""概念板块数据加载器 - 从拼音命名的 parquet 文件加载概念板块成分股。

数据来源:
  30 个 gn_*.parquet 文件位于 data_cache/temp/concept_members/
  每个文件以拼音缩写命名, 包含该概念板块的全部成分股。

用法:
    from qdata.data.concept_loader import load_concept_board_mapping
    concepts = load_concept_board_mapping()
    # -> {"充电桩": ["600021.SH", ...], "风电": [...], ...}
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger(__name__)

# -- 拼音->中文名称映射 -------------------------------------------
# 来源: 同花顺概念板块拼音缩写标准命名
PINYIN_TO_CHINESE: dict[str, str] = {
    "QFIIzc": "QFII重仓",
    "bxzc": "保险重仓",
    "cgjr": "参股金融",
    "cxy": "创新药",
    "cytq": "充电桩",
    "dtjj": "低碳经济",
    "fd": "风电",
    "gf": "光伏",
    "gfgn": "光伏概念",
    "gfjg": "国防军工",
    "gqjl": "股权激励",
    "hHg": "沪H股",
    "hhsj": "沪深A股",
    "hwqc": "华为汽车",
    "jght": "军工航天",
    "jjzc": "基金重仓",
    "jmrh": "军民融合",
    "jnhb": "节能环保",
    "jrcg": "金融改革",
    "ldc": "锂电池",
    "qszc": "券商重仓",
    "rzrq": "融资融券",
    "sbzc": "社保重仓",
    "shbd": "上海本地",
    "tzh": "碳中和",
    "xtzc": "信托重仓",
    "yjyj": "业绩预降",
    "yjys": "业绩预升",
    "zjtx": "资金调仓",
    "zzgn": "整体上市",
}

# -- 单例缓存 --------------------------------------------
_concept_mapping: dict[str, list[str]] | None = None


def _discover_pinyin_files(cache_dir: Path | None = None) -> dict[str, Path]:
    """扫描所有 gn_*.parquet 文件, 返回 {pinyin: Path} 映射"""
    if cache_dir is None:
        from qdata.core.config import CACHE_DIR as _CD
        cache_dir = _CD
    base = cache_dir / "temp" / "concept_members"
    if not base.exists():
        logger.warning("Concept members directory not found: %s", base)
        return {}
    files = sorted(base.glob("gn_*.parquet"))
    result: dict[str, Path] = {}
    for f in files:
        pinyin = f.stem.replace("gn_", "")
        result[pinyin] = f
    return result


def _resolve_chinese_name(pinyin: str) -> str | None:
    """拼音->中文名映射, 不存在时返回 None"""
    return PINYIN_TO_CHINESE.get(pinyin)


def _load_pinyin_concept_members(files: dict[str, Path]) -> dict[str, list[str]]:
    """加载所有拼音概念文件的成分股。

    返回 {中文概念名: [symbol列表]} 字典。
    重复名称会合并。
    """
    import pandas as pd

    result: dict[str, list[str]] = {}
    for pinyin, filepath in files.items():
        chinese_name = _resolve_chinese_name(pinyin)
        if chinese_name is None:
            continue

        try:
            df = pd.read_parquet(filepath)
        except Exception as e:
            logger.warning("Failed to load concept file %s: %s", filepath, e)
            continue

        if "instrument" not in df.columns:
            continue

        symbols = [
            s for s in df["instrument"].dropna().unique()
            if isinstance(s, str) and s.strip()
        ]

        if not symbols:
            continue

        if chinese_name in result:
            existing = set(result[chinese_name])
            new = [s for s in symbols if s not in existing]
            result[chinese_name].extend(new)
        else:
            result[chinese_name] = symbols

    return result


def load_concept_board_mapping(
    force_reload: bool = False,
    cache_dir: Path | None = None,
) -> dict[str, list[str]]:
    """加载概念板块映射: {中文概念名: [股票代码列表]}

    结果会缓存到内存(单例), 后续调用直接返回。
    force_reload=True 时重新从文件加载并更新缓存。
    """
    global _concept_mapping

    if _concept_mapping is not None and not force_reload:
        return _concept_mapping

    files = _discover_pinyin_files(cache_dir)
    if not files:
        logger.warning("No pinyin concept files found")
        _concept_mapping = {}
        return _concept_mapping

    _concept_mapping = _load_pinyin_concept_members(files)
    logger.info(
        "Loaded %d concept themes from %d pinyin files",
        len(_concept_mapping), len(files),
    )

    return _concept_mapping


def get_concept_names() -> list[str]:
    """获取所有可用的概念板块中文名称"""
    mapping = load_concept_board_mapping()
    return sorted(mapping.keys())


def get_concept_stocks(concept_name: str) -> list[str]:
    """获取指定概念板块的股票列表。不存在时返回空列表。"""
    mapping = load_concept_board_mapping()
    return list(mapping.get(concept_name, []))


def get_stock_concepts(symbol: str) -> list[str]:
    """获取股票所属的所有概念板块。"""
    mapping = load_concept_board_mapping()
    result: list[str] = []
    for concept_name, symbols in mapping.items():
        if symbol in symbols:
            result.append(concept_name)
    return result
