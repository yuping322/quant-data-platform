"""Recheck legacy event projections against whole, independently queried disclosures."""

import re
from decimal import Decimal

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


def _named_branch(name):
    """Never collapse omnibus channels or try to match abbreviated aliases."""
    if name.count("营业部") != 1 or re.search(
        r"专用|交易单元|机构|股通|匿名|不详|其他|未知|未披露|合计|某|席位|总部", name
    ):
        return False
    match = re.fullmatch(
        r"[\u4e00-\u9fff]{2,}?证券(?:股份有限公司|有限责任公司|有限公司)?([\u4e00-\u9fff\d]*)营业部", name
    )
    return match is not None and len(match[1].removesuffix("证券")) >= 2


def _branch_totals(panel):
    """Count an identical, two-sided branch once for summary arithmetic only."""
    named = panel.loc[panel.broker.map(_named_branch)]
    repeated = named.loc[named.broker.duplicated(keep=False)]
    if repeated.empty:
        return panel
    for _, pair in repeated.groupby("broker"):
        if (
            len(pair) != 2
            or set(pair.type) != {"0", "1"}
            or not pair[["buy_amount", "sell_amount"]].gt(0).all().all()
            or len(pair[MONEY].drop_duplicates()) != 1
        ):
            return None
    # Preserve every original row (including its side) in the proof and the
    # archive comparison. Only the independent summary uses this projection.
    return panel.loc[~(panel.broker.isin(repeated.broker) & panel.type.eq("1"))]


def _exact_totals(panel, summary):
    """Reconcile each published amount, with no inferred zero stored in its place."""
    for col in MONEY:
        amounts = panel[col].dropna()
        if amounts.empty or not np.isfinite(summary[col]):
            return False
        total = sum(Decimal(str(value)) for value in amounts)
        if total != Decimal(str(summary[col])) or (col != "net_amount" and total <= 0):
            return False
    return True


def _confirm_issuer(fetch, group, checks):
    """Confirm the complete per-stock, per-day multiset, including noncandidate seats."""
    if checks.get("issuer_requests", 0) >= 50 or checks.get("issuer_errors", 0) >= 3:
        return False
    checks["issuer_requests"] = checks.get("issuer_requests", 0) + 1
    checks["requests"] += 1
    try:
        raw = fetch.pages(
            "top_inst", trade_date=group.date.iloc[0].strftime("%Y%m%d"), ts_code=group.symbol.iloc[0]
        )
        issuer = raw.rename(
            columns={
                "trade_date": "date",
                "ts_code": "symbol",
                "exalter": "broker",
                "side": "type",
                "buy": "buy_amount",
                "sell": "sell_amount",
                "net_buy": "net_amount",
            }
        )
        # Tushare omits the synthetic rank. Keep the original rank check
        # across reasons and compare all provider fields by multiplicity.
        fields = [field for field in _SEAT if field != "rank" or "rank" in issuer]
        return (
            len(issuer) == len(group)
            and set(fields) <= set(issuer)
            and _same(group, _standard(issuer, fields), fields)
        )
    except Exception:
        checks["issuer_errors"] = checks.get("issuer_errors", 0) + 1
        return False


def _reason_panel(group, summaries, checks, fetch, public=None):
    """Reconcile all reasons. A differing panel can prove only a common named branch."""

    def reject(reason):
        rejected = checks.setdefault("rejected_panels", {})
        rejected[reason] = rejected.get(reason, 0) + 1
        if public is None or reason not in {"summary_amounts", "ambiguous_branch"}:
            return None
        # An inconclusive gross/net aggregation must never decide a disputed
        # seat. Require an independent publication of both complete sides and
        # every reported summary, plus the complete issuer re-query. Never
        # assign an old claim to a reason, a channel or a repeated branch.
        named = [
            broker
            for broker, claims in base.groupby("broker")
            if len(claims) == 1
            and _named_branch(broker)
            and all(_same(claims, panel.loc[panel.broker.eq(broker)], projection) for panel in panels[1:])
        ]
        if named and public.confirm(group, summaries) and _confirm_issuer(fetch, group, checks):
            checks["public_branch_panels"] = checks.get("public_branch_panels", 0) + 1
            return base.loc[base.broker.isin(named)]
        return None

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
    identical = all(_same(base, panel, projection) for panel in panels[1:])
    if (
        group[["buy_amount", "sell_amount"]].isna().all(axis=1).any()
        or group[["buy_amount", "sell_amount"]].lt(0).any().any()
    ):
        return reject("invalid_amount")
    discrepancy = group.buy_amount.fillna(0) - group.sell_amount.fillna(0) - group.net_amount
    totals = base[MONEY].sum(min_count=1).to_numpy(float)
    if discrepancy.abs().gt(0.01).any() or not np.isfinite(totals).all() or not (totals[:2] > 0).all():
        return reject("invalid_net_or_total")
    summary_rows = [_branch_totals(panel) for panel in panels]
    if any(rows is None for rows in summary_rows):
        return reject("ambiguous_branch")
    netted = any(len(rows) != len(panel) for rows, panel in zip(summary_rows, panels, strict=True))
    # Preserve a direct ten-row match when the published summary itself
    # includes both sides. Never choose a subset based on the desired total.
    if identical and np.allclose(summaries[MONEY].to_numpy(float), totals, rtol=0, atol=0.01):
        return base
    if identical and not netted:
        return reject("summary_amounts")

    # No reason is selected for an old seat. Only exact named branches
    # occurring with the same sides and amounts in every reason may qualify.
    common = [
        broker
        for broker, claims in base.groupby("broker")
        if _named_branch(broker)
        and all(_same(claims, panel.loc[panel.broker.eq(broker)], projection) for panel in panels[1:])
    ]
    if not common:
        return reject("different_seats")
    by_reason = summaries.set_index("reason")
    for rows in summary_rows:
        if not _exact_totals(rows, by_reason.loc[rows.reason.iloc[0]]):
            return reject("summary_amounts")
    if not _confirm_issuer(fetch, group, checks):
        return reject("issuer_unconfirmed")
    if netted:
        checks["dual_side_panels"] = checks.get("dual_side_panels", 0) + 1
    if not identical:
        checks["common_branch_panels"] = checks.get("common_branch_panels", 0) + 1
    return base.loc[base.broker.isin(common)]


def _seats(fetch, frame, prior, disputed, checks):
    approved = []
    public = None
    if getattr(fetch, "trial_seat_witness", False) is True:
        from scripts.fulla_seat_witness import PublicSeats

        public = PublicSeats(fetch.source, checks)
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
            panel = _reason_panel(all_seats, table.loc[table.symbol.eq(symbol)], checks, fetch, public)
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
                    projected.empty
                    or previous[["reason", "rank"]].notna().any().any()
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
        if checks.get("common_branch_panels") or checks.get("dual_side_panels"):
            checks["witness"] = "top_list+top_inst.ts_code"
        if checks.get("public_branch_panels"):
            checks["witness"] = "top_list+top_inst.ts_code+eastmoney.buy_sell_summary"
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
