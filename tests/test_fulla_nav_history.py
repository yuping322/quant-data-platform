from datetime import date
from threading import Lock
from time import sleep

import pandas as pd
import pytest

from scripts.fulla_backfill import TushareBackfillClient
from scripts.fulla_coverage import files_for, read
from scripts.fulla_cross_market import backfill_external

DAY = "20251222"
WEEK = list(pd.bdate_range(DAY, periods=5).strftime("%Y%m%d"))
TABLES = ["fund_nav", "etf_nav_premium"]


def source(tmp_path, days):
    root = tmp_path / "market_data"
    (root / "meta").mkdir(parents=True)
    (root / "daily").mkdir()
    dates = pd.to_datetime(days)
    pd.DataFrame({"date": dates, "is_trading_day": True}).to_parquet(root / "meta/trading_calendar.parquet")
    pd.DataFrame({"date": dates, "etf_code": "ETF", "close": 1.5}).to_parquet(root / "daily/etf_hist.parquet")
    return root


def backfill(root, pro, days, names=TABLES):
    client = TushareBackfillClient(pro=pro, min_interval_sec=0, max_retries=1)
    return backfill_external(
        root,
        client,
        pd.Timestamp(days[0]).date(),
        pd.Timestamp(days[-1]).date(),
        date(2026, 12, 31),
        names,
        confirmed_only=True,
    )


def batch(day, market):
    return pd.DataFrame(
        {
            "ts_code": ["ETF" if market == "E" else "FUND", market + ".A"],
            "nav_date": day,
            "ann_date": [day, None],
            "unit_nav": [1.2, None],
            "accum_nav": [1.3, 1.1],
            "net_asset": [500.0, 100.0],
        }
    )


class Feed:
    def __init__(self, change=lambda df: df):
        self.calls = []
        self.change = change

    def fund_nav(self, *, market, offset, limit, ts_code=None, nav_date=None, start_date=None, end_date=None):
        assert limit == 1000
        self.calls.append((market, ts_code, nav_date, start_date, end_date, offset))
        if not ts_code:
            frame = batch(nav_date, market)
        else:
            days = pd.bdate_range(start_date, end_date).strftime("%Y%m%d")
            frame = pd.concat([batch(day, market).iloc[[1]] for day in days], ignore_index=True)
            if market == "O":
                frame = self.change(frame)
        return frame.iloc[offset : offset + limit]


def test_grouped_recheck_uses_real_client_and_keeps_raw_key_pairs(tmp_path):
    root = source(tmp_path, WEEK)

    def recover(frame):
        frame.loc[1, ["unit_nav", "ann_date"]] = [1.09, WEEK[2]]
        return frame.iloc[::-1]

    pro = Feed(recover)
    premium, nav = backfill(root, pro, WEEK)
    assert len(pro.calls) == 2 * len(WEEK) + 2
    for market in ("E", "O"):
        assert pro.calls.count((market, market + ".A", None, WEEK[0], WEEK[-1], 0)) == 1
    assert nav["added_rows"] == 11 and nav["nav_rechecked"] == 10 and nav["nav_recovered"] == 1
    assert nav["nav_unpriced_held"] == 9 and not nav["complete"]
    assert premium["nav_unpriced_held"] == 5 and premium["added_rows"] == 5
    assert premium["review_files"] == nav["review_files"][:1]
    verified = read(root, "fund_nav").query("fund_code == 'O.A'")
    assert verified.date.item() == date(2025, 12, 23)
    assert verified.ann_date.item() == date(2025, 12, 24) and verified.nav.item() == 1.09
    for rel in nav["review_files"]:
        evidence = pd.read_parquet(tmp_path / rel)
        assert evidence.by_day_nav_date.tolist() == evidence.by_code_nav_date.tolist()
        assert evidence.by_day_ts_code.tolist() == evidence.by_code_ts_code.tolist()
        assert evidence.by_code_unit_nav.isna().all() and evidence.by_day_ann_date.isna().all()
    replay = backfill(root, Feed(recover), WEEK)
    assert [r["added_rows"] for r in replay] == [0, 0]
    assert [r["review_files"] for r in replay] == [r["review_files"] for r in (premium, nav)]


@pytest.mark.parametrize(
    "change,reason",
    [
        (lambda df: df.iloc[1:], "empty_response"),
        (lambda df: df.assign(ts_code="OTHER"), "identity_mismatch"),
        (lambda df: df.assign(market="E"), "identity_mismatch"),
        (lambda df: df.assign(nav_date="20251221"), "identity_mismatch"),
        (lambda df: pd.concat([df, df.iloc[[0]]]), "ambiguous_response"),
        (lambda df: df.assign(unit_nav=1.0, ann_date="20270101"), "unverified_announcement"),
        (lambda df: df.assign(net_asset=200, unit_nav=1.1, ann_date=WEEK[-1]), "field_mismatch"),
        (lambda df: df.assign(net_asset=200), "source_unpriced"),
        (lambda df: df.assign(unit_nav=0), "source_unpriced"),
        (lambda df: df.assign(ann_date=WEEK[-1]), "source_unpriced"),
        (lambda df: 1 / 0, "request_failed"),
    ],
)
def test_uncertain_range_blocks_both_views(tmp_path, change, reason):
    root = source(tmp_path, WEEK)
    premium, nav = backfill(root, Feed(change), WEEK)
    assert nav["status"] == "invalid_nav" and nav["nav_diagnostics"]["O"][reason] >= 1
    assert premium["status"] == "blocked" and premium["blocked_by"] == ["fund_nav"]
    for report in (premium, nav):
        assert not report["complete"] and not report["added_rows"] and not report["rows_after"]
        assert not files_for(root, report["table"])
    assert not list(tmp_path.glob(".nav-*"))


def test_late_conflict_rolls_back_earlier_windows_and_preserves_prior_shard(tmp_path):
    days = ["20250102", "20250303", "20251222"]
    root = source(tmp_path, days)
    prior = root / "daily/fund_nav.parquet"
    pd.DataFrame(
        {"date": [date(2025, 12, 22)], "ann_date": [date(2025, 12, 22)], "fund_code": ["ETF"], "nav": 1.4}
    ).to_parquet(prior)
    before = prior.read_bytes()
    premium, nav = backfill(root, Feed(), days)
    assert nav["status"] == "conflict" and premium["status"] == "blocked"
    assert nav["rows_after"] == nav["rows_before"] == 1 and not nav["audit"]["added"]
    assert (tmp_path / nav["audit"]["review_file"]).is_file()
    assert files_for(root, "fund_nav") == [prior] and prior.read_bytes() == before
    assert not files_for(root, "etf_nav_premium")


def test_missing_days_are_scoped_to_the_input_market(tmp_path):
    class Empty(Feed):
        def fund_nav(self, **params):
            if params["market"] == "O" and params.get("nav_date") == WEEK[1]:
                return pd.DataFrame()
            return super().fund_nav(**params).iloc[:1].copy()

    root = source(tmp_path, WEEK)
    premium, nav = backfill(root, Empty(), WEEK)
    assert nav["status"] == "ok" and not nav["complete"] and nav["nav_missing_sessions"] == {"O": [WEEK[1]]}
    assert nav["added_rows"] == 9
    assert premium["complete"] and not premium["nav_missing_sessions"]


def test_positive_missing_publication_blocks_after_an_earlier_good_window(tmp_path):
    class Missing(Feed):
        def fund_nav(self, **params):
            data = super().fund_nav(**params)
            if params.get("nav_date") == DAY and params["market"] == "O":
                data.loc[0, "ann_date"] = None
            return data

    days = ["20250102", DAY]
    root = source(tmp_path, days)
    premium, nav = backfill(root, Missing(), days)
    assert nav["status"] == "missing_publication" and nav["missing_publication"] == 1
    assert premium["status"] == "blocked" and not any(files_for(root, name) for name in TABLES)


def test_109_rechecks_share_22_ranges_and_page_every_day_with_three_workers(tmp_path):
    root = source(tmp_path, WEEK)

    class Many:
        def __init__(self):
            self.active = self.peak = 0
            self.calls = []
            self.lock = Lock()

        def fund_nav(
            self, *, market, limit, offset, ts_code=None, nav_date=None, start_date=None, end_date=None
        ):
            with self.lock:
                self.active += 1
                self.peak = max(self.peak, self.active)
                self.calls.append((ts_code, nav_date, offset))
            sleep(0.008)
            try:
                assert market == "E" and limit == 1000
                if ts_code:
                    dates = pd.bdate_range(start_date, end_date).strftime("%Y%m%d")
                    return pd.DataFrame(
                        {
                            "ts_code": ts_code,
                            "nav_date": dates,
                            "ann_date": None,
                            "unit_nav": None,
                            "accum_nav": 1.5,
                        }
                    )
                data = pd.DataFrame(
                    {
                        "ts_code": ["ETF", *[f"{i}.SH" for i in range(1000)]],
                        "nav_date": nav_date,
                        "ann_date": nav_date,
                        "unit_nav": 1.2,
                        "accum_nav": 1.5,
                    }
                )
                data.loc[1 : 21 if nav_date == WEEK[-1] else 22, ["unit_nav", "ann_date"]] = None
                return data.iloc[offset : offset + limit]
            finally:
                with self.lock:
                    self.active -= 1

    pro = Many()
    (report,) = backfill(root, pro, WEEK, ["etf_nav_premium"])
    assert report["added_rows"] == 5 and report["nav_rechecked"] == report["nav_unpriced_held"] == 109
    assert 1 < pro.peak <= 3 and len(pro.calls) == 2 * 5 + 22
    assert all(pro.calls.count((None, day, 1000)) == 1 for day in WEEK)


@pytest.mark.parametrize("overlap", ["identical", "partial", "off_date", "wrong_market"])
def test_day_pages_cannot_overlap_or_ignore_market_and_day(tmp_path, overlap):
    root = source(tmp_path, [DAY])

    class Bad:
        def fund_nav(self, *, offset, nav_date, limit, market):
            data = pd.DataFrame(
                {
                    "ts_code": list(map(str, range(limit))),
                    "nav_date": nav_date,
                    "ann_date": nav_date,
                    "unit_nav": 1.0,
                }
            )
            if not offset or overlap == "identical":
                return data
            if overlap == "partial":
                return data.iloc[1:]
            one = data.iloc[:1].assign(ts_code="NEW")
            return one.assign(nav_date="20251221") if overlap == "off_date" else one.assign(market="X")

    with pytest.raises((RuntimeError, ValueError), match=r"pagination|Overlapping|Unexpected"):
        backfill(root, Bad(), [DAY], ["fund_nav"])
    assert not files_for(root, "fund_nav")


class Undated(Feed):
    def __init__(self, reply=lambda frame: frame, priced_days=None):
        super().__init__()
        self.reply = reply
        self.priced_days = priced_days or WEEK

    def fund_nav(self, **params):
        params.setdefault("limit", 1000)
        params.setdefault("offset", 0)
        frame = super().fund_nav(**params).copy()
        if params["market"] == "E":
            return frame.iloc[:1]
        priced = frame.nav_date.isin(self.priced_days) & frame.ts_code.eq("O.A")
        frame.loc[priced, "unit_nav"] = 1.015
        return self.reply(frame) if params.get("ts_code") else frame


def test_verified_announcement_never_changes_nav_and_shares_range_with_unpriced(tmp_path):
    root = source(tmp_path, WEEK)

    def response(frame):
        frame.loc[1, "ann_date"] = WEEK[3]
        return frame.iloc[::-1]

    pro = Undated(response, priced_days=WEEK[1:3])
    premium, nav = backfill(root, pro, WEEK)
    assert [call[1] for call in pro.calls if call[1]] == ["O.A"]
    assert premium["complete"] and not premium["nav_rechecked"]
    assert nav["status"] == "ok" and not nav["complete"] and nav["nav_rechecked"] == 5
    assert nav["nav_diagnostics"]["O"]["positive_missing_announcement"] == 2
    assert nav["nav_announcement_recovered"] == nav["nav_recovered"] == 1
    assert nav["nav_unannounced_held"] == 1 and nav["nav_unpriced_held"] == 3
    first, second = nav["review_files"]
    assert "/nav_unpriced/" in first and "/nav_unannounced/" in second
    evidence = pd.read_parquet(tmp_path / second)
    assert evidence.reason.item() == "missing_announcement"
    assert evidence.by_day_unit_nav.item() == evidence.by_code_unit_nav.item() == 1.015
    assert evidence.by_day_nav_date.item() == evidence.by_code_nav_date.item() == WEEK[2]
    assert evidence.by_day_ann_date.isna().all() and evidence.by_code_ann_date.isna().all()
    visible = read(root, "fund_nav").query("fund_code == 'O.A'")
    assert visible.nav.item() == 1.015 and visible.date.item() == date(2025, 12, 23)
    assert visible.ann_date.item() == date(2025, 12, 25)
    replay = backfill(root, Undated(response, priced_days=WEEK[1:3]), WEEK)[1]
    assert not replay["added_rows"] and replay["review_files"] == nav["review_files"]


@pytest.mark.parametrize("announcement", [DAY, "20261231"])
def test_verified_publication_inclusive_bounds(tmp_path, announcement):
    root = source(tmp_path, [DAY])
    pro = Undated(lambda frame: frame.assign(ann_date=announcement))
    _, nav = backfill(root, pro, [DAY])
    assert nav["complete"] and nav["nav_announcement_recovered"] == 1 and not nav["review_files"]
    visible = read(root, "fund_nav").query("fund_code == 'O.A'")
    assert visible.ann_date.item() == pd.Timestamp(announcement).date()


@pytest.mark.parametrize(
    "reply,reason",
    [
        (lambda df: df.iloc[:0], "empty_response"),
        (lambda df: pd.concat([df, df]), "ambiguous_response"),
        (lambda df: df.assign(market="E"), "identity_mismatch"),
        (lambda df: df.assign(ts_code="OTHER"), "identity_mismatch"),
        (lambda df: df.assign(nav_date="20251221"), "identity_mismatch"),
        (lambda df: df.assign(unit_nav=1.0151, ann_date=DAY), "price_mismatch"),
        (lambda df: df.assign(unit_nav=1.0), "price_mismatch"),
        (lambda df: df.assign(unit_nav=None), "price_mismatch"),
        (lambda df: df.assign(net_asset=99, ann_date=DAY), "field_mismatch"),
        (lambda df: df.drop(columns=["net_asset"]), "field_mismatch"),
        (lambda df: df.assign(accum_nav=None), "field_mismatch"),
        (lambda df: df.assign(ann_date="20251221"), "unverified_announcement"),
        (lambda df: df.assign(ann_date="20270101"), "unverified_announcement"),
        (lambda df: df.assign(ann_date="not-a-date"), "unverified_announcement"),
        (lambda df: df.drop(columns=["ann_date"]), "unverified_announcement"),
    ],
)
def test_bad_priced_recheck_remains_blocking(tmp_path, reply, reason):
    root = source(tmp_path, [DAY])
    premium, nav = backfill(root, Undated(reply), [DAY])
    assert nav["status"] == "missing_publication" and nav["missing_publication"] == 1
    assert nav["nav_diagnostics"]["O"][reason] == 1 and not nav["review_files"]
    assert not nav["nav_announcement_recovered"] and not nav["nav_unannounced_held"]
    assert premium["status"] == "blocked" and not any(files_for(root, name) for name in TABLES)


def test_default_scope_never_rechecks_or_exempts_positive_missing_announcement(tmp_path):
    root = source(tmp_path, [DAY])
    pro = Undated()
    client = TushareBackfillClient(pro=pro, min_interval_sec=0, max_retries=1)
    d = date(2025, 12, 22)
    (nav,) = backfill_external(root, client, d, d, d, ["fund_nav"])
    assert nav["status"] == "missing_publication" and not nav["nav_rechecked"]
    assert not any(call[1] for call in pro.calls) and not files_for(root, "fund_nav")
