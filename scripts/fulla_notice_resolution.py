"""Record retagging observations without backdating a new category to the original notice."""

import re

import pandas as pd

from qdata.providers._free_utils import normalize_cn_symbol
from scripts.fulla_coverage import _quarantine, files_for
from scripts.fulla_events import A_SHARE, fetch_event

_NAME = "stock_announcement"
_SOURCE = "eastmoney.ann"
_ID = ["symbol", "announce_date", "title", "url"]


def _claims(rows, urls):
    """One complete claim per issuer and article. A changed title or day is a conflict."""
    pick = rows.loc[rows.url.isin(urls), [*_ID, "category", "_source"]].copy()
    if len(pick) != len(urls) or pick.url.duplicated().any() or pick.isna().any().any():
        raise ValueError("Incomplete or duplicate notices")
    if not pick["_source"].eq(_SOURCE).all():
        raise ValueError("Unverified notice origin")
    pick["announce_date"] = pd.to_datetime(pick.announce_date, errors="raise").dt.date
    tags = {}
    for row in pick.itertuples():
        url = re.fullmatch(r"https://data\.eastmoney\.com/notices/detail/(\d{6})/AN\d+\.html", row.url)
        if (
            not url
            or not A_SHARE.fullmatch(url[1])
            or normalize_cn_symbol(url[1])[1] != row.symbol
            or not row.title.strip()
        ):
            raise ValueError("Invalid notice identity")
        labels = [part.strip() for part in row.category.split(",")]
        if not all(labels) or len(set(labels)) != len(labels):
            raise ValueError("Invalid notice categories")
        tags[(row.symbol, row.announce_date, row.title, row.url)] = tuple(sorted(labels))
    return tags


def verify_notice_categories(source, frame, observed, report):
    """Confirm metadata only by re-reading complete disclosure days. Keep the original tag."""
    count = report.get("existing_key_changes", 0)
    if (
        report.get("state") != "conflict"
        or not 0 < count <= 50
        or report.get("held")
        or report.get("changed_fields") != {"category": count}
        or not report.get("review_file")
    ):
        return report
    try:
        changed = pd.read_parquet(source.parent / report["review_file"])
        urls = changed.url.unique().tolist()
        if len(urls) != count:
            return report
        updated = _claims(changed, urls)
        if updated != _claims(frame.assign(_source=_SOURCE), urls):
            return report
        days = sorted({key[1] for key in updated})
        if len(days) > 3 or max(days) > observed:
            return report
        old = pd.concat(
            [pd.read_parquet(p, filters=[("url", "in", urls)]) for p in files_for(source, _NAME)],
            ignore_index=True,
        )
        initial = _claims(old, urls)
        if updated.keys() != initial.keys() or any(initial[k] == updated[k] for k in updated):
            return report
        proof = []
        for day in days:
            daily, origin = fetch_event(_NAME, day, day, observed)
            if (
                origin != _SOURCE
                or daily.empty
                or not pd.to_datetime(daily.announce_date).dt.date.eq(day).all()
            ):
                return report
            proof.append(daily.assign(_source=origin))
        if updated != _claims(pd.concat(proof, ignore_index=True), urls):
            return report
        seen = pd.Timestamp.now(tz="Asia/Shanghai")
        history = changed.assign(
            original_category=changed.url.map(old.set_index("url").category),
            observed_at=seen,
        )
        evidence = _quarantine(source, _NAME, "notice_category_updates", history)
    except Exception:
        # The first reading is still in review. A failed second read proves nothing.
        return {**report, "notice_recheck_failed": True}
    result = dict(report)
    result.update(
        state="ok",
        existing_key_changes=0,
        verified_category_updates=count,
        category_evidence=evidence,
        observed_fields=result.pop("changed_fields"),
    )
    return result
