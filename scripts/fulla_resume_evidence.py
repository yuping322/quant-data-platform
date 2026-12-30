"""Corroborate explicitly documented resumptions missing from a later provider replay."""

from datetime import date

import duckdb
import pandas as pd

from scripts.fulla_coverage import files_for

# Issuer notice 2026-005 continued the Jan 14-15 halt on Jan 16 for one day.
# https://pdf.dfcfw.com/pdf/H2_AN202601151817153193_1.pdf
# Securities Times identified the actual Jan 19 resumption on that morning.
# https://www.stcn.com/article/detail/3599484.html
# Open and close are independently recorded in the following post-session report.
# https://stock.10jqka.com.cn/20260120/c674158013.shtml
# Neither an expected date nor the next non-empty daily bar establishes a resumption.
DOCUMENTED = {
    ("688005.SH", date(2026, 1, 19), "R"): (date(2026, 1, 14), 29.88, 33.18, "AN202601151817153193"),
}


# The issuer's continuing-halt notices supersede two preliminary R flags.
# https://paper.cnstock.com/html/2026-01/15/content_2170059.htm
# https://star.sse.com.cn/disclosure/listedinfo/announcement/c/new/2026-01-16/688005_20260116_ZIG4.pdf
EXTENDED = {
    ("688005.SH", date(2026, 1, 19), "R"): {date(2026, 1, 15), date(2026, 1, 16)},
}


def _verify_window(source, key, live):
    symbol, day, _ = key
    start, opened, closed, _ = DOCUMENTED[key]
    same = live.loc[live.symbol.eq(symbol) & live.date.between(start, day)]
    flags = same.loc[same.suspend_type.eq("R") & same.date.lt(day)]
    halted = set(same.loc[same.suspend_type.eq("S"), "date"])
    if day in halted or not set(flags.date) <= (EXTENDED[key] & halted):
        raise ValueError("Conflicting suspension observations during documented halt")
    paths = [str(path) for path in files_for(source, "stock_daily")]
    if not paths:
        raise ValueError("No daily observations for resumption check")
    with duckdb.connect() as db:
        rows = db.execute(
            """
            SELECT date::DATE, round(open, 2), round(close, 2), volume > 0
            FROM read_parquet(?, union_by_name=true, hive_partitioning=false)
            WHERE symbol=? AND date::DATE BETWEEN ? AND ?
            """,
            [paths, symbol, start, day],
        ).fetchall()
    if rows != [(day, opened, closed, True)]:
        raise ValueError("Published observations do not corroborate the documented resumption")
    return flags.index


def superseded_flags(source, live):
    """Separate contradicted provider flags only for dated extensions with no trading."""
    held = []
    for key, (start, *_) in DOCUMENTED.items():
        symbol, day, kind = key
        scoped = live.loc[live.symbol.eq(symbol) & live.date.between(start, day)]
        if scoped.suspend_type.eq(kind).any() or scoped.date.eq(day).any():
            held.extend(_verify_window(source, key, live))
    return live.loc[held]


def corroborate(source, missing, live):
    """Require the archived event, dated external evidence and the exact published unadjusted session."""
    records, evidence = [], []
    for key in missing[["symbol", "date", "suspend_type"]].itertuples(index=False, name=None):
        if key not in DOCUMENTED:
            continue
        symbol, day, kind = key
        _verify_window(source, key, live)
        notice = DOCUMENTED[key][3]
        records.append({"symbol": symbol, "date": day, "suspend_type": kind})
        evidence.append({"symbol": symbol, "date": day.isoformat(), "notice": notice, "type": kind})
    return pd.DataFrame(records), evidence
