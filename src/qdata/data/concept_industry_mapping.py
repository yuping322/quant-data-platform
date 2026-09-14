"""概念板块↔申万一级行业映射。

通过成分股交集计算概念板块与 SW L1 行业的对应关系，
用于概念级轮动研究（H2）。静态映射，基于当前成分股快照。
"""
from __future__ import annotations

import logging
from collections import defaultdict

from qdata.data.concept_loader import load_concept_board_mapping

logger = logging.getLogger(__name__)

_concept_industry_map: dict[str, list[str]] | None = None
_industry_concept_map: dict[str, list[str]] | None = None
_manager = None

MIN_OVERLAP = 3


def _get_manager():
    global _manager
    if _manager is None:
        from qdata.core.config import CACHE_DIR
        from qdata.schemas import TABLES
        from qdata.core.store import StoreManager

        _manager = StoreManager(str(CACHE_DIR / "market_data"), table_registry=TABLES)
    return _manager


def _load_industry_mapping() -> dict[str, str]:
    """读取 industry 表最新快照，按 symbol → SW L1 行业名建映射。

    之前这里硬编码了具体某天的分区路径
    (``fetch_date=2026-07-04/data.parquet``)——一次性写死的快照会随着
    数据不断同步而永久落后于最新分区，且在没有这个具体分区的环境上
    （比如全新 clone）直接读不到任何数据。改用 StoreManager 读最新分区，
    与 industry 表实际的增量更新方式保持一致。
    """
    manager = _get_manager()
    latest = manager.latest_partition_value("industry")
    if latest is None:
        logger.warning("No industry data available (industry table is empty)")
        return {}
    df = manager.read("industry", partition_value=latest)
    if df is None or df.empty:
        return {}
    df["symbol"] = df["symbol"].str.upper()
    result: dict[str, str] = {}
    for _, row in df.iterrows():
        sym = str(row["symbol"]).strip()
        ind = str(row["industry_l1"]).strip()
        if sym and ind and ind.lower() != "nan":
            result[sym] = ind
    return result


def _build_maps(force_reload: bool = False):
    global _concept_industry_map, _industry_concept_map
    if _concept_industry_map is not None and not force_reload:
        return _concept_industry_map, _industry_concept_map or {}

    concepts = load_concept_board_mapping(force_reload=force_reload)
    stock_to_l1 = _load_industry_mapping()

    if not concepts or not stock_to_l1:
        _concept_industry_map = {}
        _industry_concept_map = {}
        return _concept_industry_map, _industry_concept_map

    industry_stocks: dict[str, set[str]] = defaultdict(set)
    for sym, ind in stock_to_l1.items():
        industry_stocks[ind].add(sym)

    ci_map: dict[str, list[tuple[str, int]]] = {}
    for concept_name, members in concepts.items():
        member_set = set(members)
        industry_overlaps: list[tuple[str, int]] = []
        for ind_name, ind_stocks in industry_stocks.items():
            overlap = len(member_set & ind_stocks)
            if overlap >= MIN_OVERLAP:
                industry_overlaps.append((ind_name, overlap))
        industry_overlaps.sort(key=lambda x: x[1], reverse=True)
        ci_map[concept_name] = industry_overlaps

    concept_industry: dict[str, list[str]] = {}
    for concept_name, overlaps in ci_map.items():
        concept_industry[concept_name] = [ind for ind, _ in overlaps[:5]]

    industry_concept: dict[str, list[str]] = defaultdict(list)
    for concept_name, industries in concept_industry.items():
        for ind in industries:
            industry_concept[ind].append(concept_name)

    _concept_industry_map = dict(concept_industry)
    _industry_concept_map = dict(industry_concept)

    logger.info(
        "Concept->Industry: %d concepts -> %d industries",
        len(_concept_industry_map), len(_industry_concept_map),
    )
    return _concept_industry_map, _industry_concept_map


def load_concept_industry_mapping(force_reload: bool = False) -> dict[str, list[str]]:
    ci, _ = _build_maps(force_reload=force_reload)
    return ci


def get_concept_industry_map() -> dict[str, list[str]]:
    return load_concept_industry_mapping()


def get_industry_concept_map() -> dict[str, list[str]]:
    _, ic = _build_maps()
    return ic


def get_concept_industries(concept_name: str) -> list[str]:
    mapping = load_concept_industry_mapping()
    return mapping.get(concept_name, [])


def get_industry_concepts(industry_name: str) -> list[str]:
    mapping = get_industry_concept_map()
    return mapping.get(industry_name, [])


__all__ = [
    "load_concept_industry_mapping",
    "get_concept_industry_map",
    "get_industry_concept_map",
    "get_concept_industries",
    "get_industry_concepts",
]
