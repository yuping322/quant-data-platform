import json
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_etf_evidence as evidence
from scripts.fulla_coverage import read
from scripts.fulla_cross_market import backfill_external
from scripts.fulla_snapshot import digest

DAY = date(2025, 2, 10)
STOP = date(2025, 2, 28)
CURRENT = "snap_20250402203000_1234567890"
EARLIER = "snap_20250330163000_1234567890"


def _shard(root, name="a", **fields):
    path = root / "market_data" / "daily" / "etf_share_flow" / f"{name}.parquet"
    path.parent.mkdir(exist_ok=True, parents=True)
    pd.DataFrame({"date": DAY, **fields}).to_parquet(path, index=False)
    return path


def _commit(root, created="2025-04-02T20:30:00+00:00", sid=CURRENT, *, status="COMMITTED", sha=None):
    folder = root / "snapshots"
    folder.mkdir(exist_ok=True)
    files = {
        p.relative_to(root / "market_data").as_posix(): sha or digest(p)
        for p in (root / "market_data").rglob("*.parquet")
    }
    doc = {
        "snapshot_id": sid,
        "status": status,
        "created_at": created,
        "metadata": {"source": "FullA", "fulla_files": files},
    }
    (folder / f"{sid}.json").write_text(json.dumps(doc, allow_nan=False))
    if sid == CURRENT:
        (folder / "CURRENT").write_text(CURRENT)


def test_exact_snapshot_bound_stays_separate_from_announcements(tmp_path):
    path = _shard(
        tmp_path,
        etf_code=["A", "B", "C", "D", "E", "F", "G"],
        fd_share=[10, 20, 30, 40, 50, 60, -1],
        ann_date=[None, date(2025, 2, 12), DAY, None, None, date(2025, 1, 1), None],
        available_at=[None, None, None, date(2025, 5, 1), None, None, None],
        known_at=[None, None, None, None, "2025-05-02", None, None],
        _source="v1-legacy",
    )
    initial = digest(path)
    _commit(tmp_path)
    _commit(tmp_path, "2025-03-30T16:30:00Z", EARLIER)
    (report,) = evidence.run(tmp_path / "market_data", DAY, STOP)
    assert report["filled_rows"] == 3 and report["observation_only"] == 1 and report["source_announced"] == 2
    assert report["unresolved_rows"] == 3
    data = pd.read_parquet(path)
    assert data.available_at[:4].tolist() == [
        date(2025, 4, 1),
        date(2025, 2, 12),
        date(2025, 2, 11),
        date(2025, 5, 1),
    ]
    assert data.available_at[4:].isna().all()
    assert pd.isna(data.ann_date.iloc[0]) and data._source.eq("v1-legacy").all()
    assert data.loc[0, "_share_receipt_snapshot"] == EARLIER
    assert data.loc[0, "_share_receipt_sha256"] == initial
    assert data.loc[0, "_share_receipt_time"] == "2025-03-31T00:30:00+08:00"
    _commit(tmp_path)
    stable = digest(path)
    (result,) = evidence.run(tmp_path / "market_data", DAY, STOP)
    assert result["filled_rows"] == 0 and digest(path) == stable


@pytest.mark.parametrize(
    ("stamp", "status", "sha"),
    [
        ("2025-03-30T16:30:00", "COMMITTED", None),
        ("2025-03-30T16:30:00Z", "STAGING", None),
        ("2025-03-30T16:30:00Z", "COMMITTED", "a" * 64),
        ("2025-02-10T16:30:00Z", "COMMITTED", None),
    ],
)
def test_old_bad_receipts_cannot_backdate_v1(tmp_path, stamp, status, sha):
    path = _shard(tmp_path, etf_code=["A"], fd_share=[33])
    _commit(tmp_path)
    _commit(tmp_path, stamp, EARLIER, status=status, sha=sha)
    evidence.run(tmp_path / "market_data", DAY, STOP)
    assert pd.read_parquet(path).available_at.item() == date(2025, 4, 4)


def test_ambiguous_history_untouched_and_mutated_files_rejected(tmp_path):
    path = _shard(
        tmp_path, etf_code=["A", "B", "C"], fd_share=[33, 100, 150], available_at=[None, None, "2025-05-06"]
    )
    _shard(tmp_path, "other", etf_code=["A"], fd_share=[34])
    _commit(tmp_path)
    (report,) = evidence.run(tmp_path / "market_data", DAY, STOP)
    assert report["duplicate_rows_held"] == 2
    out = pd.read_parquet(path)
    assert pd.isna(out.available_at[0]) and out.available_at[1:].tolist() == ["2025-04-04", "2025-05-06"]
    with pytest.raises(ValueError, match="Unverified"):
        evidence.run(tmp_path / "market_data", DAY, STOP)


def _nav_case(tmp_path, reply):
    (tmp_path / "meta").mkdir()
    (tmp_path / "daily").mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    pd.DataFrame({"date": [DAY], "etf_code": ["A"], "close": [2.2]}).to_parquet(
        tmp_path / "daily/etf_hist.parquet"
    )
    calls = []

    def query(api, **params):
        assert api == "fund_nav"
        if params["market"] == "O":
            return pd.DataFrame()
        raw = pd.DataFrame(
            {
                "ts_code": ["A"],
                "nav_date": ["20250210"],
                "ann_date": ["20250211"],
                "unit_nav": [0.0],
                "accum_nav": [2.5],
            }
        )
        if "ts_code" not in params:
            return raw
        calls.append(params)
        assert params["ts_code"] == "A" and params["start_date"] == params["end_date"] == "20250210"
        return reply(raw.assign(unit_nav=2.0))

    results = backfill_external(
        tmp_path, SimpleNamespace(call=query), DAY, DAY, STOP, ["fund_nav", "etf_nav_premium"]
    )
    assert len(calls) == 1
    return results


def test_unique_nav_retry_shared_by_both_views(tmp_path):
    results = _nav_case(tmp_path, lambda x: x)
    for result in results:
        assert result["nav_rechecked"] == result["nav_recovered"] == result["added_rows"] == 1
        assert result["nav_recheck_failed"] == 0
    assert read(tmp_path, "fund_nav").nav.item() == 2
    assert read(tmp_path, "etf_nav_premium").premium_rate.item() == pytest.approx(0.1)


@pytest.mark.parametrize(
    "reply",
    [
        lambda x: x.assign(ann_date="20250212"),
        lambda x: x.assign(nav_date="20250211"),
        lambda x: x.assign(ts_code="B"),
        lambda x: x.assign(accum_nav=10),
        lambda x: x.assign(unit_nav=-2),
        lambda x: pd.concat([x, x.assign(unit_nav=3)]),
    ],
)
def test_unconfirmed_nav_is_not_published(tmp_path, reply):
    for item in _nav_case(tmp_path, reply):
        assert item["status"] == "invalid_nav" and item["invalid_nav"] == item["nav_recheck_failed"] == 1
        assert not item["added_rows"] and not item["nav_recovered"]


def test_snapshot_visibility_at_eight_and_t_plus_one_even_with_same_day_disclosure(tmp_path):
    from qdata.api import DataQuery, open_client
    from scripts.fulla_cross_market import etf_publication
    from scripts.fulla_snapshot import build

    path = _shard(tmp_path, etf_code=["510300.SH", "510500.SH"], fd_share=[30.0, 70.0], ann_date=[DAY, None])
    source = tmp_path / "market_data"
    raw = pd.read_parquet(path)
    assert etf_publication(raw, DAY, shares=True).available_at.dt.date.tolist() == [date(2025, 2, 11)] * 2
    build(tmp_path, source, minimum=1)
    (report,) = evidence.run(source, DAY, DAY)
    assert report["filled_rows"] == 2
    sid = build(tmp_path, source, allow_replace={"etf_share_flow"}, minimum=1)
    client = open_client(tmp_path, snapshot=sid)
    assert pd.read_parquet(path).ann_date.isna().sum() == 1
    for i, day in enumerate(pd.read_parquet(path).available_at):
        for hour, visible in (("07:59:59", i), ("08:00:00", i + 1)):
            stamp = f"{day}T{hour}+08:00"
            result = client.query(DataQuery("etf_share_flow", knowledge_time=stamp))
            assert len(result.data) == visible
    (replay,) = evidence.run(source, DAY, DAY)
    assert not replay["filled_rows"] and not replay["replaced_files"]


def test_legacy_same_day_visibility_can_only_move_later(tmp_path):
    path = _shard(
        tmp_path, etf_code=["A", "B"], fd_share=[30, 50], ann_date=[DAY, DAY], available_at=[DAY, STOP]
    )
    _commit(tmp_path)
    (report,) = evidence.run(tmp_path / "market_data", DAY, STOP)
    assert report["delayed_rows"] == 1 and not report["filled_rows"]
    assert pd.read_parquet(path).available_at.tolist() == [date(2025, 2, 11), STOP]


def _missing_nav_case(tmp_path, batch, answer, *, confirmed_only=False):
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    calls = []

    def query(api, **params):
        assert api == "fund_nav"
        market = params["market"]
        if "ts_code" not in params:
            return batch.get(market, pd.DataFrame())
        assert params["start_date"] == params["end_date"] == "20250210"
        calls.append((market, params["ts_code"]))
        return answer(market, params["ts_code"])

    (report,) = backfill_external(
        tmp_path, SimpleNamespace(call=query), DAY, DAY, STOP, ["fund_nav"], confirmed_only=confirmed_only
    )
    json.dumps(report, allow_nan=False)
    return report, calls


@pytest.mark.parametrize("announcement", [None, "", pd.NaT])
def test_nav_recovers_real_missing_disclosure_from_matching_issuer(tmp_path, announcement):
    raw = pd.DataFrame(
        {
            "ts_code": ["510300.SH"],
            "nav_date": ["20250210"],
            "ann_date": [announcement],
            "unit_nav": [None],
            "accum_nav": [1.75],
        }
    )

    def recheck(market, code):
        return raw.assign(ann_date="20250212", unit_nav=1.5)

    report, calls = _missing_nav_case(tmp_path, {"E": raw}, recheck)
    assert calls == [("E", "510300.SH")]
    assert report["added_rows"] == report["nav_recovered"] == 1
    counters = report["nav_diagnostics"]["E"]
    assert counters["missing_announcement"] == counters["missing_nav"] == counters["recovered"] == 1
    data = read(tmp_path, "fund_nav")
    assert data.ann_date.item() == date(2025, 2, 12) and data.nav.item() == 1.5


def test_nav_diagnostics_classify_unpriced_duplicate_and_conflicting_source_rows(tmp_path):
    exchange = pd.DataFrame(
        {
            "ts_code": ["A", "B", "C", "C", "D", "D", "E", "F"],
            "nav_date": "20250210",
            "unit_nav": [0, None, None, 1, None, 1, -2, float("inf")],
            "ann_date": [None, None, None, None, None, "20250212", None, None],
            "accum_nav": [None, 1, 1, 1, 1, 1, 1, 1],
        }
    )
    otc = pd.DataFrame({"ts_code": ["Z"], "nav_date": ["20250210"], "unit_nav": [None], "accum_nav": [1]})

    def recheck(market, code):
        row = pd.DataFrame(
            {
                "ts_code": [code],
                "nav_date": "20250210",
                "unit_nav": 1.3,
                "ann_date": "20250212",
                "accum_nav": 1,
            }
        )
        if code == "B":
            return row.assign(unit_nav=None, ann_date=None)
        if code == "E":
            return row.assign(ann_date="20250301")
        if code == "F":
            return row.assign(market="O")
        return row

    report, calls = _missing_nav_case(tmp_path, {"E": exchange, "O": otc}, recheck)
    assert calls == [("E", "A"), ("E", "B"), ("E", "E"), ("E", "F"), ("O", "Z")]
    counts = report["nav_diagnostics"]["E"]
    assert counts["invalid"] == counts["missing_announcement"] == 6
    assert counts["missing_nav"] == 3 and counts["nonpositive_nav"] == 2 and counts["nonfinite_nav"] == 1
    assert counts["duplicate_key"] == counts["positive_same_key"] == 1
    assert counts["duplicate_fund_day"] == counts["positive_same_fund_day"] == 2
    assert counts["no_other_fields"] == counts["field_mismatch"] == 1
    assert counts["source_unpriced"] == counts["unverified_announcement"] == counts["identity_mismatch"] == 1
    assert report["nav_diagnostics"]["O"]["recovered"] == 1
    assert report["nav_recheck_failed"] == 4 and report["invalid_nav"] == 6
    assert report["status"] == "invalid_nav" and not report["added_rows"]
    assert not (tmp_path / "daily" / "fund_nav").exists()


@pytest.mark.parametrize(
    "change",
    [
        {"ann_date": None},
        {"ann_date": "20250209"},
        {"nav_date": "20250209"},
        {"accum_nav": 4.5},
        {"ts_code": "OTHER"},
        {"market": "O"},
    ],
)
def test_matching_day_alone_cannot_repair_missing_nav(tmp_path, change):
    raw = pd.DataFrame({"ts_code": ["ABC"], "nav_date": "20250210", "unit_nav": [None], "accum_nav": 1.0})

    def recheck(market, code):
        return raw.assign(ann_date="20250211", unit_nav=0.9).assign(**change)

    report, calls = _missing_nav_case(tmp_path, {"E": raw}, recheck)
    assert len(calls) == 1 and report["invalid_nav"] == report["nav_recheck_failed"] == 1
    assert report["added_rows"] == 0


def _with_unpriced():
    return pd.DataFrame(
        {
            "ts_code": ["A", "B"],
            "nav_date": "20250210",
            "ann_date": [None, "20250212"],
            "unit_nav": [None, 1.2],
            "accum_nav": [1.5, 1.8],
            "net_asset": [100.0, 200.0],
        }
    )


def test_confirmed_only_holds_identically_unpriced_source_with_evidence(tmp_path):
    raw = _with_unpriced()

    def answer(market, code):
        return raw.iloc[:1].copy()

    report, calls = _missing_nav_case(tmp_path, {"E": raw}, answer, confirmed_only=True)
    assert calls == [("E", "A")] and report["added_rows"] == 1 and report["status"] == "ok"
    assert report["scope"] == "confirmed_priced_nav" and not report["complete"]
    assert report["nav_unpriced_held"] == report["nav_diagnostics"]["E"]["source_unpriced"] == 1
    assert report["nav_diagnostics"]["E"]["unpriced_held"] == 1 and not report["nav_recovered"]
    out = read(tmp_path, "fund_nav")
    assert (
        out.fund_code.tolist() == ["B"] and out.nav.item() == 1.2 and out.ann_date.item() == date(2025, 2, 12)
    )
    (rel,) = report["review_files"]
    assert rel.startswith("disclosure_review/nav_unpriced/fund_nav/")
    evidence = pd.read_parquet(tmp_path.parent / rel)
    assert evidence["ts_code"].tolist() == ["A"] and evidence.market.tolist() == ["E"]
    for prefix in ("by_day", "by_code"):
        assert evidence[f"{prefix}_unit_nav"].isna().all()
        assert evidence[f"{prefix}_ann_date"].isna().all()
        assert evidence[f"{prefix}_accum_nav"].item() == 1.5


def test_no_unpriced_exemption_by_default(tmp_path):
    raw = _with_unpriced()
    report, _ = _missing_nav_case(tmp_path, {"E": raw}, lambda *_: raw.iloc[:1])
    assert report["status"] == "invalid_nav" and not report["added_rows"]
    assert report["nav_unpriced_held"] == 0


@pytest.mark.parametrize(
    "change",
    [
        {"ann_date": "20250211"},
        {"accum_nav": 2.4},
        {"net_asset": 120.0},
        {"unit_nav": 0.0},
        {"unit_nav": -1.0},
        {"unit_nav": "bad"},
        {"ts_code": "OTHER"},
        {"nav_date": "20250211"},
        {"market": "O"},
        {"accum_nav": None, "net_asset": None},
    ],
)
def test_confirmed_only_never_discards_uncertain_observations(tmp_path, change):
    raw = _with_unpriced()
    report, _ = _missing_nav_case(
        tmp_path, {"E": raw}, lambda *_: raw.iloc[:1].assign(**change), confirmed_only=True
    )
    assert report["status"] == "invalid_nav" and not report["added_rows"]
    assert not report["nav_unpriced_held"] and not report["complete"]


def test_positive_without_announcement_still_blocks_with_held_rows(tmp_path):
    raw = _with_unpriced().assign(ann_date=None)
    report, _ = _missing_nav_case(tmp_path, {"E": raw}, lambda *_: raw.iloc[:1], confirmed_only=True)
    assert report["status"] == "missing_publication" and not report["added_rows"]
    assert report["nav_unpriced_held"] == report["nav_diagnostics"]["E"]["positive_missing_announcement"] == 1
    assert not report["complete"]


@pytest.mark.parametrize("value", [0.0, -1.0, "invalid"])
def test_initial_zero_negative_or_malformed_remains_blocked(tmp_path, value):
    raw = _with_unpriced()
    bad = raw.astype({"unit_nav": "object"})
    bad.at[0, "unit_nav"] = value
    report, _ = _missing_nav_case(tmp_path, {"E": bad}, lambda *_: raw.iloc[:1], confirmed_only=True)
    assert report["status"] == "invalid_nav" and not report["nav_unpriced_held"] and not report["added_rows"]


def test_all_unpriced_batch_has_no_verified_scope_to_publish(tmp_path):
    raw = _with_unpriced().iloc[:1]
    report, _ = _missing_nav_case(tmp_path, {"E": raw}, lambda *_: raw, confirmed_only=True)
    assert report["status"] == "empty" and not report["complete"] and not report["added_rows"]
    assert report["nav_unpriced_held"] == 1 and not report["nav_recovered"]


def test_unpriced_archive_shared_between_nav_views_and_independent_by_market(tmp_path):
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    (source / "daily").mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(source / "meta/trading_calendar.parquet")
    pd.DataFrame({"date": [DAY], "etf_code": ["B"], "close": [1.3]}).to_parquet(
        source / "daily/etf_hist.parquet"
    )
    frames = {"E": _with_unpriced(), "O": _with_unpriced().assign(ts_code=["C", "D"])}
    calls = []

    def query(api, **params):
        market = params["market"]
        if "ts_code" not in params:
            return frames[market]
        calls.append(params["ts_code"])
        return frames[market].iloc[:1].assign(unit_nav=None)

    premium, nav = backfill_external(
        source,
        SimpleNamespace(call=query),
        DAY,
        DAY,
        STOP,
        ["fund_nav", "etf_nav_premium"],
        confirmed_only=True,
    )
    assert calls == ["A", "C"]
    assert premium["status"] == nav["status"] == "ok" and not premium["complete"] and not nav["complete"]
    assert premium["nav_unpriced_held"] == premium["added_rows"] == 1
    assert (
        nav["nav_unpriced_held"] == nav["added_rows"] == 2
        and premium["review_files"] == nav["review_files"][:1]
    )
    evidence_files = list((tmp_path / "disclosure_review/nav_unpriced/fund_nav").glob("*.parquet"))
    assert len(evidence_files) == 2
    assert {pd.read_parquet(p).market.item() for p in evidence_files} == {"E", "O"}
    assert read(source, "etf_nav_premium").premium_rate.item() == pytest.approx(1.3 / 1.2 - 1)
    assert set(read(source, "fund_nav").fund_code) == {"B", "D"}


def test_nonunique_fund_day_is_never_quarantined_as_unpriced(tmp_path):
    raw = _with_unpriced().assign(ts_code=["A", "A"])
    report, calls = _missing_nav_case(tmp_path, {"E": raw}, lambda *_: raw.iloc[:1], confirmed_only=True)
    assert not calls and report["status"] == "invalid_nav" and not report["nav_unpriced_held"]
    assert not report["added_rows"] and report["nav_diagnostics"]["E"]["positive_same_fund_day"] == 1
