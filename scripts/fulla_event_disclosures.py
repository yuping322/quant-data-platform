"""Recheck legacy event projections against whole, independently queried disclosures."""

import numpy as np
import pandas as pd

from qdata.providers._free_utils import is_valid_secucode
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import _quarantine, event_identity, files_for
from scripts.fulla_seats import DETAIL, GROUP, MONEY, NAME

_PLAN = ["symbol", "announce_date", "status"]
_MEASURES = ["repurchase_shares", "repurchase_amount", "price_low", "price_high"]
_BUYBACK = {
    "ts_code": "symbol",
    "ann_date": "announce_date",
    "proc": "status",
    "vol": "repurchase_shares",
    "amount": "repurchase_amount",
    "low_limit": "price_low",
    "high_limit": "price_high",
}
_SEAT = [*GROUP, *DETAIL, *MONEY]


def _standard(rows, fields):
    data = rows.reindex(columns=fields).copy()
    for col in fields:
        if col.endswith("date"):
            # pandas retains datetime64 for an all-NaT column, while mixed
            # batches produce object dates. Keep identical null masks comparable.
            data[col] = parse_date_series(data[col], errors="raise").dt.date.astype(object)
        elif col in MONEY + _MEASURES + ["rank"]:
            data[col] = pd.to_numeric(data[col], errors="raise").astype(float)
        else:
            data[col] = data[col].astype("string").str.strip().replace("", pd.NA)
    return data


def _same(left, right, fields):
    """Compare the complete multiset, including missingness and repeated identities."""

    def ordered(frame):
        return frame[fields].sort_values(fields).reset_index(drop=True)

    return ordered(left).equals(ordered(right))


def _reason_panel(group, summaries, checks):
    """Each reported reason must carry the exact same full set of ten seats.

    A projection onto the former, reason-free grain is then unique. Never
    assign any one of these reasons to an old row or count a repeated trade.
    """

    def reject(reason):
        rejected = checks.setdefault("rejected_panels", {})
        rejected[reason] = rejected.get(reason, 0) + 1

    reasons = group.reason.unique()
    if len(reasons) < 2:
        return reject("single_reason")
    if set(reasons) != set(summaries.reason) or summaries.reason.duplicated().any():
        return reject("summary_reasons")
    if (
        group[GROUP + DETAIL + ["net_amount"]].isna().any().any()
        or group.duplicated(GROUP + DETAIL).any()
        or group.duplicated([*GROUP, "type", "reason", *MONEY]).any()
        or group[MONEY].isin([np.inf, -np.inf]).any().any()
    ):
        return reject("invalid_seat")
    panels = [panel for _, panel in group.groupby("reason")]
    base = panels[0]
    projection = [col for col in _SEAT if col != "reason"]
    if any(panel.type.value_counts().to_dict() != {"0": 5, "1": 5} for panel in panels):
        return reject("seat_counts")
    if not all(_same(base, panel, projection) for panel in panels[1:]):
        return reject("different_seats")
    if (
        base[["buy_amount", "sell_amount"]].isna().all(axis=1).any()
        or base[["buy_amount", "sell_amount"]].lt(0).any().any()
    ):
        return reject("invalid_amount")
    # An absent side is not a quoted zero. Require the signed net to
    # corroborate every reported side and the independent totals to agree.
    discrepancy = base.buy_amount.fillna(0) - base.sell_amount.fillna(0) - base.net_amount
    totals = base[MONEY].sum(min_count=1).to_numpy(float)
    if discrepancy.abs().gt(0.01).any() or not np.isfinite(totals).all() or not (totals[:2] > 0).all():
        return reject("invalid_net_or_total")
    if not np.allclose(summaries[MONEY].to_numpy(float), totals, rtol=0, atol=0.01):
        return reject("summary_amounts")
    return base


def _seats(fetch, frame, prior, disputed, checks):
    approved = []
    old = prior.groupby(GROUP, sort=False)
    for day, rows in disputed.groupby("date"):
        if not fetch.start <= day <= fetch.end or checks["errors"] >= 3:
            continue
        checks["requests"] += 1
        try:
            raw = fetch.pages("top_list", trade_date=day.strftime("%Y%m%d"))
            table = _standard(
                raw.rename(
                    columns={
                        "ts_code": "symbol",
                        "trade_date": "date",
                        "l_buy": "buy_amount",
                        "l_sell": "sell_amount",
                    }
                ),
                ["symbol", "date", "reason", *MONEY],
            )
            if table.empty or not table.date.eq(day).all():
                continue
        except Exception:
            checks["errors"] += 1
            continue
        for symbol, disputed_stock in rows.groupby("symbol"):
            if not is_valid_secucode(symbol):
                continue
            all_seats = frame.loc[frame.date.eq(day) & frame.symbol.eq(symbol)]
            panel = _reason_panel(all_seats, table.loc[table.symbol.eq(symbol)], checks)
            if panel is None:
                continue
            checks["verified_panels"] += 1
            for broker, claims in disputed_stock.groupby("broker"):
                identity = day, symbol, broker
                if identity not in old.groups or not _same(
                    claims, all_seats.loc[all_seats.broker.eq(broker)], _SEAT
                ):
                    continue
                previous = old.get_group(identity)
                projected = panel.loc[panel.broker.eq(broker)]
                fields = [*GROUP, "type", *MONEY]
                if (
                    previous[["reason", "rank"]].notna().any().any()
                    or previous.duplicated(fields).any()
                    or not projected[MONEY].fillna(0).ne(0).any(axis=1).all()
                    or not _same(previous, projected, fields)
                ):
                    continue
                approved.extend(claims.index)
    return approved


def _notices(raw, fields):
    rows = raw.rename(columns=_BUYBACK)
    if not set(fields) <= set(rows):
        raise ValueError("Missing buyback fields")
    return _standard(rows, fields)


def _plans(fetch, frame, prior, disputed, checks):
    """A proposal has no executed volume or period. Prove the entire unchanged proposal.

    Require the original money and price limit, both dates' null masks,
    and a single matching notice in each of the range, day and issuer queries.
    """
    approved = []
    fields = [*_PLAN, *_MEASURES, "end_date"]
    old = prior.groupby(_PLAN)
    incoming = frame.groupby(_PLAN)
    for day, rows in disputed.groupby("announce_date"):
        if not fetch.start <= day <= fetch.end or checks["errors"] >= 3:
            continue
        stamp = day.strftime("%Y%m%d")
        notices = None
        for i, row in rows.iterrows():
            identity = row.symbol, day, row.status
            if (
                row.status not in {"预案", "股东大会通过", "董事会通过"}
                or not is_valid_secucode(row.symbol)
                or pd.notna(row.end_date)
                or pd.notna(row.repurchase_shares)
                or not 0 < row.repurchase_amount < np.inf
                or not 0 < row.price_high < np.inf
                or (pd.notna(row.price_low) and not 0 < row.price_low <= row.price_high)
                or identity not in old.groups
                or identity not in incoming.groups
            ):
                continue
            claim = rows.loc[[i]]
            original = old.get_group(identity)
            if (
                not original._legacy.all()
                or not _same(claim, original, fields)
                or not _same(claim, incoming.get_group(identity), fields)
            ):
                continue
            if checks["requests"] >= 90 or checks["errors"] >= 3:
                return approved
            try:
                if notices is None:
                    checks["requests"] += 1
                    notices = _notices(fetch.pages("repurchase", ann_date=stamp), fields)
                    if notices.empty or not notices.announce_date.eq(day).all():
                        break
                selected = notices.loc[notices.symbol.eq(row.symbol) & notices.status.eq(row.status)]
                if not _same(claim, selected, fields):
                    continue
                checks["requests"] += 1
                raw = fetch.pages("repurchase", ts_code=row.symbol, start_date=stamp, end_date=stamp)
                company = _notices(raw, fields)
                if (
                    company.empty
                    or not (company.symbol.eq(row.symbol) & company.announce_date.eq(day)).fillna(False).all()
                ):
                    continue
                if _same(claim, company.loc[company.status.eq(row.status)], fields):
                    approved.append(i)
            except Exception:
                checks["errors"] += 1
    return approved


def verify_event_disclosures(fetch, name, frame, report):
    """Narrow only the legacy-identity review set. No archived key is rewritten."""
    count = report.get("existing_key_changes", 0)
    if name not in (NAME, "repurchase") or report.get("state") != "conflict":
        return report
    if not count or report.get("changed_fields") != {"legacy_identity": count}:
        return report
    source = fetch.source
    checks = {"requests": 0, "errors": 0}
    audit = {**report, "disclosure_checks": checks}
    try:
        original = pd.read_parquet(source.parent / report["review_file"]).reset_index(drop=True)
        if len(original) != count:
            return audit
        seats = name == NAME
        fields = _SEAT if seats else [*_PLAN, *_MEASURES, "end_date"]
        raw = event_identity(name, frame)
        if not set(fields) <= set(raw) or not set(fields) <= set(original):
            return audit
        current = _standard(raw, fields)
        review = _standard(original, fields)
        parts = []
        for path in files_for(source, name):
            part = pd.read_parquet(path)
            history = _standard(part, fields)
            history["_legacy"] = "end_date" not in part and set(_MEASURES) <= set(part)
            parts.append(history)
        prior = pd.concat(parts, ignore_index=True)
        if seats:
            checks["verified_panels"] = 0
            confirmed = _seats(fetch, current, prior, review, checks)
        else:
            confirmed = _plans(fetch, current, prior, review, checks)
        if not confirmed:
            return audit
        checks["verified_rows"] = len(confirmed)
        checks["witness"] = "top_list" if seats else "repurchase.ann_date+issuer"
        verified = original.loc[sorted(confirmed)]
        checks["evidence"] = _quarantine(source, name, "verified_disclosures", verified)
        remaining = original.drop(index=confirmed)
        if not remaining.empty:
            path = _quarantine(source, name, "existing_keys", remaining)
            audit.update(
                review_file=path,
                existing_key_changes=len(remaining),
                changed_fields={"legacy_identity": len(remaining)},
            )
        else:
            for key in ("existing_key_changes", "review_file", "changed_fields"):
                del audit[key]
            if not audit.get("held"):
                audit["state"] = "ok"
    except Exception:
        checks["errors"] += 1
        return {**report, "disclosure_checks": checks}
    return audit
