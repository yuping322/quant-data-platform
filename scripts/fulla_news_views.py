"""Aggregate tagged headlines using the public qdata v1.0.1 rule scorer."""

import json
import math
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from scripts.fulla_coverage import files_for, read
from scripts.fulla_news import DEFAULT_NEWS_DAYS, news_start

# Lexicon and scoring rules from v1.0.1 src/qdata/data/news/sentiment_scorer.py.
_LEXICON = json.loads(Path(__file__).with_name("fulla_news_lexicon.json").read_text(encoding="utf-8"))
ALL_POSITIVE = frozenset(_LEXICON["POSITIVE_WORDS"])
ALL_NEGATIVE = frozenset(_LEXICON["NEGATIVE_WORDS"])
NEGATION_WORDS = frozenset(_LEXICON["NEGATION_WORDS"])
DEGREE_ADVERBS = _LEXICON["DEGREE_ADVERBS"]
_NEGATION_END_TOKENS = set("。\uff01\uff1f\uff1b\uff0c,!?;:. ")
_NEGATION_TURN_WORDS = {"但", "但是", "不过", "然而"}


def _tokenize(text: str) -> list[str]:
    tokens: list[str] = []
    i = 0
    while i < len(text):
        matched = False
        for length in (4, 3, 2):
            if i + length <= len(text):
                chunk = text[i : i + length]
                if (
                    chunk in ALL_POSITIVE
                    or chunk in ALL_NEGATIVE
                    or chunk in NEGATION_WORDS
                    or chunk in DEGREE_ADVERBS
                ):
                    tokens.append(chunk)
                    i += length
                    matched = True
                    break
        if not matched:
            tokens.append(text[i])
            i += 1
    return tokens


def score_sentiment(text: str) -> float:
    if not text or not isinstance(text, str):
        return 0.0

    tokens = _tokenize(text)
    if not tokens:
        return 0.0

    total_score = 0.0
    word_count = 0
    negation_active = False
    degree_multiplier = 1.0

    for tok in tokens:
        if tok in DEGREE_ADVERBS:
            degree_multiplier = DEGREE_ADVERBS[tok]
            continue

        if tok in NEGATION_WORDS:
            negation_active = True
            continue

        weight = 0.0
        if tok in ALL_POSITIVE:
            weight = 1.0
        elif tok in ALL_NEGATIVE:
            weight = -1.0

        if weight != 0.0:
            if negation_active:
                weight = -weight
                negation_active = False
            weighted = weight * degree_multiplier
            total_score += weighted
            word_count += 1
            degree_multiplier = 1.0
        elif negation_active and (tok in _NEGATION_TURN_WORDS or all(c in _NEGATION_END_TOKENS for c in tok)):
            negation_active = False

    if word_count == 0:
        return 0.0

    raw_score = total_score / math.sqrt(word_count)
    normalized = max(-1.0, min(1.0, raw_score))
    return round(normalized, 4)


# Only explicitly tagged mainland equities participate in the stock and industry views.
_EQUITY = r"(?:(?:60[0135]|688)\d{3}\.SH|(?:00[0-3]|30[01])\d{3}\.SZ|(?:43\d|8[378]\d|920)\d{3}\.BJ)"


def _articles(source: Path, name: str, start: date, observed: date) -> pd.DataFrame:
    column = "date" if name == "news_raw" else "pub_date"
    parts = []
    for path in files_for(source, name):
        # Use Parquet statistics for date shards, without loading a growing archive of article bodies.
        filters = None
        if pa.types.is_date(pq.read_schema(path).field(column).type):
            filters = [(column, ">=", start), (column, "<", observed)]
        part = pd.read_parquet(path, filters=filters)
        if not part.empty:
            parts.append(part)
    if not parts:
        return pd.DataFrame()
    frame = pd.concat(parts, ignore_index=True)
    dates = pd.to_datetime(frame[column].astype("string"), format="mixed", errors="raise")
    frame["date"] = dates.dt.date
    frame = frame.loc[(dates >= pd.Timestamp(start)) & (dates < pd.Timestamp(observed))].copy()
    if name == "stock_news":
        frame = frame.loc[frame.symbol.astype("string").str.fullmatch(_EQUITY, na=False)].copy()
    if frame.empty:
        return frame
    # A Sina flash can have a body but no headline. Never stringify missing values as text.
    for col in ("title", "content"):
        if col not in frame:
            frame[col] = ""
        frame[col] = frame[col].astype("string").fillna("").str.strip()
    frame["text"] = frame.title.where(frame.title != "", frame.content)
    frame = frame.loc[frame.text != ""].copy()
    if name == "news_raw":
        frame["source_id"] = frame.content_hash
    keys = ["date", "source_id"] + (["symbol"] if name == "stock_news" else [])
    frame = frame.dropna(subset=keys).drop_duplicates([*keys, "title", "content"])
    if frame.duplicated(keys).any():
        raise ValueError(f"Ambiguous article IDs in {name}")
    return frame


def _daily(articles: pd.DataFrame) -> pd.DataFrame:
    if articles.empty:
        return pd.DataFrame()
    scores = articles.text.map(score_sentiment)
    daily = (
        articles.assign(score=scores, positive=scores.gt(0))
        .groupby(["symbol", "date"], as_index=False)
        .agg(
            sentiment_mean=("score", "mean"),
            sentiment_std=("score", "std"),
            news_volume=("source_id", "size"),
            positive_ratio=("positive", "mean"),
            source_count=("source", "nunique"),
        )
    )
    daily["sentiment_std"] = daily.sentiment_std.fillna(0.0)
    daily["sentiment_zscore"] = float("nan")  # No 20-day history in this view.
    return daily.round({"sentiment_mean": 4, "positive_ratio": 4})


def _asof(frame: pd.DataFrame, day: date, *, rotating: bool = False) -> pd.DataFrame:
    """Whole observations supersede older members. Concept boards rotate independently."""
    if frame.empty:
        return frame
    dates = pd.to_datetime(frame.fetch_date.astype("string"), format="mixed", errors="raise")
    dates = dates[dates <= pd.Timestamp(day)]
    if dates.empty:
        return frame.iloc[:0]
    latest = dates.groupby(frame.concept_code).transform("max") if rotating else dates.max()
    return frame.loc[dates.index[dates == latest]].drop_duplicates()


def _industries(source: Path, daily: pd.DataFrame) -> pd.DataFrame:
    if daily.empty:
        return pd.DataFrame()
    observations = read(source, "industry")
    has_pit = "in_date" in observations.columns and observations["in_date"].notna().any()
    rows = []
    for day, stocks in daily.groupby("date"):
        if has_pit:
            obs = observations.copy()
            in_dt = pd.to_datetime(obs["in_date"].astype("string"), format="mixed", errors="coerce")
            out_dt = (
                pd.to_datetime(obs["out_date"].astype("string"), format="mixed", errors="coerce")
                if "out_date" in obs.columns
                else pd.Series(pd.NaT, index=obs.index)
            )
            cutoff = pd.Timestamp(day)
            active = obs.loc[in_dt.le(cutoff) & (out_dt.isna() | out_dt.gt(cutoff))].copy()
            if active.empty:
                members = _asof(observations, day)
            else:
                active["_in_dt"] = in_dt.loc[active.index]
                active["_fetch_dt"] = (
                    pd.to_datetime(active["fetch_date"].astype("string"), format="mixed", errors="coerce")
                    if "fetch_date" in active.columns
                    else pd.Series(pd.NaT, index=active.index)
                )
                members = (
                    active.sort_values(["_in_dt", "_fetch_dt"], kind="mergesort")
                    .drop_duplicates(subset=["symbol"], keep="last")
                )
        else:
            members = _asof(observations, day)
        if members.empty:
            continue
        members = members[["symbol", "industry_l1"]].dropna().drop_duplicates(subset=["symbol"], keep="last")
        mapped = stocks.merge(members, on="symbol", validate="1:1")
        totals = members.industry_l1.value_counts()
        for industry, group in mapped.groupby("industry_l1"):
            values = group.sentiment_mean
            ranking = group[["symbol", "sentiment_mean"]]
            rows.append(
                {
                    "industry": industry,
                    "date": day,
                    "stock_count": len(group),
                    "coverage_ratio": round(len(group) / totals[industry], 4),
                    "sentiment_mean": round(values.mean(), 4),
                    "sentiment_std": round(values.std(), 4) if len(group) > 1 else 0.0,
                    "news_volume_total": group.news_volume.sum(),
                    "positive_ratio": round(values.gt(0).mean(), 4),
                    "sentiment_zscore_mean": float("nan"),
                    "top_stocks": ranking.nlargest(3, "sentiment_mean").to_json(orient="records"),
                    "bottom_stocks": ranking.nsmallest(3, "sentiment_mean").to_json(orient="records"),
                }
            )
    return pd.DataFrame(rows)


def _concepts(source: Path, tagged: pd.DataFrame, start: date, observed: date) -> pd.DataFrame:
    boards = read(source, "concept_list")
    if boards.empty:
        return pd.DataFrame()
    memberships = read(source, "concept_member")
    flashes = _articles(source, "news_flash", start, observed)
    # The raw and flash tables may contain the same article under different keys.
    # Prefer provider article IDs and use raw only on days with no flash sample.
    missing = {start + timedelta(days=i) for i in range((observed - start).days)}
    if not flashes.empty:
        missing.difference_update(flashes.date)
    if missing:
        raw = _articles(source, "news_raw", start, observed)
        if not raw.empty:
            raw = raw.loc[raw.date.isin(missing)]
            if not raw.empty:
                flashes = pd.concat([flashes, raw], ignore_index=True)
    if flashes.empty:
        return pd.DataFrame()
    flashes["search"] = (flashes.title + " " + flashes.content).str.casefold()
    flashes["score"] = flashes.text.map(score_sentiment)
    rows = []
    for day, articles in flashes.groupby("date"):
        dated = _asof(boards, day)
        if dated.empty:
            continue
        members = _asof(memberships, day, rotating=True)
        if not members.empty and "include_date" in members:
            included = pd.to_datetime(members.include_date.astype("string"), format="mixed", errors="raise")
            members = members.loc[included.isna() | (included <= pd.Timestamp(day))]
        tags = pd.DataFrame()
        if not tagged.empty and not members.empty and day not in missing:
            tags = tagged.loc[tagged.date == day].merge(members[["symbol", "concept_code"]], on="symbol")
        for concept, codes in dated.groupby("concept_name"):
            if not concept.strip():
                continue
            hits = articles.loc[articles.search.str.contains(concept.casefold(), regex=False)]
            if hits.empty:
                continue
            stocks = []
            if not tags.empty:
                subset = tags.source_id.isin(hits.source_id) & tags.concept_code.isin(codes.concept_code)
                stocks = sorted(tags.loc[subset, "symbol"].unique())
            rows.append(
                {
                    "concept": concept,
                    "date": day,
                    "mention_count": len(hits),
                    "sentiment_mean": round(hits.score.mean(), 4),
                    "related_stocks": json.dumps(stocks, allow_nan=False) if stocks else None,
                    "stock_count": len(stocks) if stocks else None,
                }
            )
    result = pd.DataFrame(rows)
    if not result.empty:
        result["heat_ratio"] = result.mention_count / result.groupby("date").mention_count.transform("sum")
    return result


def news_view(source: Path, name: str, observed: date, *, days: int = DEFAULT_NEWS_DAYS) -> pd.DataFrame:
    """Summarize the same completed Shanghai calendar days as the feed."""
    start = news_start(observed, days)
    articles = _articles(source, "stock_news", start, observed)
    if name == "news_sentiment_daily":
        return _daily(articles)
    if name == "industry_news_sentiment":
        return _industries(source, _daily(articles))
    if name == "concept_sentiment":
        return _concepts(source, articles, start, observed)
    raise ValueError(f"Unknown news view: {name}")
