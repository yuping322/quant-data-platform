"""Bounded, trial-only comparison with dated Eastmoney buy, sell and summary reports."""

import hashlib
import time
from collections import Counter
from decimal import Decimal

import pandas as pd
import requests

from qdata.providers._free_utils import normalize_cn_symbol
from qdata.time_utils import shanghai_now
from scripts.fulla_coverage import _quarantine
from scripts.fulla_events import REPORT_URL
from scripts.fulla_seats import MONEY, NAME

_SIDES = {"0": "BUY", "1": "SELL"}
_MAX_REQUESTS = 48


def _amounts(buy, sell, net):
    # Preserve missing sides in the signature. A positive amount must
    # actually be reported, even when the net can be recovered arithmetically.
    values = tuple(None if pd.isna(x) else Decimal(str(x)) for x in (buy, sell, net))
    b, s, n = values
    if (
        any(x is not None and not x.is_finite() for x in values)
        or (b or 0) < 0
        or (s or 0) < 0
        or (b or 0) + (s or 0) <= 0
        or (b or 0) - (s or 0) != n
    ):
        raise ValueError("Invalid seat arithmetic")
    return values


def _totals(panel, reason):
    amounts = [m for r, _, m in panel.elements() if r == reason]
    return tuple(sum(x or 0 for x in col) for col in zip(*amounts, strict=True))


class PublicSeats:
    """A single batch budget. Never retry a failed, blocked or truncated response."""

    def __init__(self, source, checks):
        self.source = source
        self.stats = checks.setdefault("public_seats", {"requests": 0, "confirmed_panels": 0})
        self.start = None

    def _report(self, code, day, side, size):
        summary = side == "summary"
        report = "RPT_DAILYBILLBOARD_DETAILSNEW" if summary else "RPT_BILLBOARD_DAILYDETAILS" + side
        params = {
            "reportName": report,
            "columns": "ALL",
            "filter": f"""(TRADE_DATE='{day}')(SECURITY_CODE="{code[:6]}")""",
            "pageNumber": 1,
            "pageSize": 500,
            "sortColumns": "TRADE_DATE" if summary else side,
            "sortTypes": "-1",
            "source": "WEB",
            "client": "WEB",
        }
        if self.stats["requests"]:
            time.sleep(0.3)
        if time.monotonic() - self.start > 90:
            raise TimeoutError
        self.stats["requests"] += 1
        response = requests.get(REPORT_URL, params=params, timeout=(3, 7), allow_redirects=False)
        if response.status_code != 200 or "Retry-After" in response.headers:
            raise ValueError("Public seat report unavailable")
        doc = response.json(parse_float=Decimal)
        if doc.get("success") is not True or doc.get("code") != 0:
            raise ValueError("Unexpected public seat response")
        result = doc["result"]
        records = result["data"]
        if (
            result["pages"] != 1
            or not isinstance(records, list)
            or not 0 < len(records) == result["count"] < 500
        ):
            raise ValueError("Incomplete public seat report")
        if len(records) != size:
            return None, None
        rows = Counter()
        for row in records:
            if (
                row["SECURITY_CODE"] != code[:6]
                or row.get("SECUCODE", code) != code
                or pd.Timestamp(row["TRADE_DATE"]) != pd.Timestamp(day)
            ):
                return None, None
            reason = row["EXPLANATION"].strip()
            if summary:
                money = _amounts(
                    row["BILLBOARD_BUY_AMT"], row["BILLBOARD_SELL_AMT"], row["BILLBOARD_NET_AMT"]
                )
                if not all(x is not None and x > 0 for x in money[:2]):
                    return None, None
                rows[reason, money] += 1
            else:
                money = _amounts(row["BUY"], row["SELL"], row["NET"])
                rows[reason, row["OPERATEDEPT_NAME"].strip(), money] += 1
        return rows, hashlib.sha256(response.content).hexdigest()

    def confirm(self, group, summaries):
        if self.stats.get("stopped") or self.stats["requests"] + 3 > _MAX_REQUESTS:
            return False
        code, day = group.symbol.iloc[0], group.date.iloc[0]
        if normalize_cn_symbol(code[:6])[1] != code:
            return False
        if self.start is None:
            self.start = time.monotonic()
        try:
            expected = {}
            for tag, side in _SIDES.items():
                rows = group.loc[group.type.eq(tag), ["reason", "broker", *MONEY]]
                expected[side] = Counter((r, b, _amounts(*m)) for r, b, *m in rows.itertuples(index=False))
            expected["summary"] = Counter(
                (r, _amounts(*m)) for r, *m in summaries[["reason", *MONEY]].itertuples(index=False)
            )
            # Check whole panels gross or with every mirrored entry counted
            # once. Never search for a subset to fit a total. The overlap
            # cannot itself establish the identity of any repeated seat.
            gross = expected["BUY"] + expected["SELL"]
            mirrored = expected["BUY"] & expected["SELL"]
            for reason, reported in expected["summary"]:
                if reported not in (_totals(gross, reason), _totals(gross - mirrored, reason)):
                    return False
        except (ArithmeticError, ValueError):
            return False
        digests = {}
        try:
            for side, entries in expected.items():
                rows, digest = self._report(code, day, side, sum(entries.values()))
                if rows != entries:
                    self.stats["mismatches"] = self.stats.get("mismatches", 0) + 1
                    return False
                digests[f"{side.lower()}_sha256"] = digest
            evidence = group.merge(
                summaries[["reason", *MONEY]], on="reason", suffixes=("", "_summary"), validate="m:1"
            ).assign(observed_at=shanghai_now(), **digests)
            path = _quarantine(self.source, NAME, "public_seat_evidence", evidence)
        except Exception:
            # Never expose a response body or continue after a rate limit.
            self.stats["stopped"] = True
            return False
        self.stats["confirmed_panels"] += 1
        self.stats.setdefault("files", []).append(path)
        return True
