"""Compare one session against the private legacy file without logging provider payloads."""

import argparse
import re
from datetime import date, timedelta

import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_backfill import TushareBackfillClient


def keys(frame, day):
    if frame.empty:
        return set()
    data = frame.rename(columns={"trade_date": "date", "ts_code": "symbol"})
    rows = data.loc[parse_date_series(data.date, errors="raise").dt.date == day]
    answers = set()
    for ticker, kind in zip(rows.symbol, rows.suspend_type, strict=True):
        if not re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", str(ticker)) or kind not in ("S", "R"):
            raise ValueError("Invalid suspension identity")
        answers.add((ticker, kind))
    return answers


def disputed_window(client, archive, symbol, day):
    """Compare only the disputed ticker in the preceding week and on the event day."""
    archive = archive.loc[archive["symbol" if "symbol" in archive else "ts_code"].eq(symbol)]
    for offset in reversed(range(8)):
        session = day - timedelta(days=offset)
        snapshot = client.pages("suspend_d", trade_date=session.strftime("%Y%m%d"), limit=1000)
        before = sorted(k for s, k in keys(archive, session) if s == symbol)
        after = sorted(k for s, k in keys(snapshot, session) if s == symbol)
        if before or after:
            yield session, before, after


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("file")
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    archive = pd.read_parquet(args.file)
    stage = keys(archive, args.day)
    client = TushareBackfillClient()
    stamp = args.day.strftime("%Y%m%d")
    market = keys(client.pages("suspend_d", trade_date=stamp, limit=1000), args.day)
    print(
        "Session",
        args.day,
        "archived",
        len(stage),
        "current",
        len(market),
        "unconfirmed",
        len(stage - market),
    )
    if len(stage - market) > 5:
        raise SystemExit("Too many differences for a single-event check")
    for symbol, kind in sorted(stage - market):
        history = client.pages("suspend_d", ts_code=symbol, start_date=stamp, end_date=stamp, limit=500)
        verified = (symbol, kind) in keys(history, args.day)
        print("Review listing", symbol, kind, "confirmed by dated lookup", verified)
        for session, before, after in disputed_window(client, archive, symbol, args.day):
            print("Event types", session, "archived", before, "current", after)
    if stage - market:
        raise SystemExit("Unreconciled suspension evidence")
