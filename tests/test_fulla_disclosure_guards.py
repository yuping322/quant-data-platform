"""Regression gates for portable event keys, session boundaries and disclosure evidence."""

from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_coverage as lake
from scripts import fulla_cycle as cycle
from scripts import fulla_supplement as feed

END = date(2026, 12, 29)
NEXT = END + timedelta(days=1)


def test_revision_before_comparison_and_old_evidence_outside_retries(tmp_path):
    root = tmp_path / "market_data"
    name = "financial_balance"
    folder = root / "quarterly" / name
    folder.mkdir(parents=True)
    rows = pd.DataFrame(
        {
            "symbol": "X",
            "report_date": "20260930",
            "pub_date": str(END),
            "report_type": "1",
            "total_assets": [1.0, 2.0],
        }
    )
    rows.iloc[1:].to_parquet(folder / "base.parquet")
    review = tmp_path / "disclosure_review" / name
    review.mkdir(parents=True)
    rows.assign(pub_date="2026-11-01").to_parquet(review / "review.parquet")

    def fetch(request):
        assert request.start == END
        return SimpleNamespace(error=None, data=rows.assign(_revision_flag=[0, 1]))

    report = cycle.weekly(root, END, 1, SimpleNamespace(fetch=fetch), datasets=[name])[name]
    assert report == {"appended": 0, "conflicting_rows_held": 0, "revisions_resolved": 1}
    assert list(review.glob("*.parquet"))


@pytest.mark.parametrize(
    ("name", "fields"),
    [
        ("stock_suspend", {"date": END, "suspend_type": ["S", "R"]}),
        ("stock_announcement", {"announce_date": END, "title": "公告", "url": ["a", "b"]}),
        ("repurchase", {"announce_date": END, "status": ["planned", "done"]}),
        (
            "dragon_tiger_detail",
            {"date": END, "broker": "机构专用", "type": "buy", "reason": "why", "buy_amount": [10, 20]},
        ),
        ("equity_pledge", {"announce_date": END, "pledgor": "P", "pledgee": ["A", "B"], "pledge_shares": 12}),
        (
            "stock_pledge_detail",
            {"announce_date": END, "pledgor": "P", "pledgee": ["A", "B"], "pledge_shares": 12},
        ),
        (
            "shareholder_changes",
            {"announce_date": END, "shareholder": "A", "direction": "IN", "change_shares": [10, 20]},
        ),
    ],
)
def test_multiple_events_survive_and_reverse_order_is_idempotent(tmp_path, name, fields):
    frame = pd.DataFrame(dict(symbol="X", **fields))
    assert lake.append(tmp_path, name, frame, "fixture")["added"] == 2
    replay = lake.append(tmp_path, name, frame.iloc[::-1], "fixture")
    assert replay == {"added": 0, "held": 0, "state": "ok"}


def test_rank_shift_and_legacy_without_key_are_held(tmp_path):
    root = tmp_path / "market_data"
    name = "dragon_tiger_detail"
    frame = pd.DataFrame(
        {
            "symbol": "X",
            "date": END,
            "broker": "机构专用",
            "type": "buy",
            "reason": "why",
            "buy_amount": [10, 20],
        }
    )
    assert lake.append(root, name, frame.iloc[-1:], "fixture")["added"] == 1
    report = lake.append(root, name, frame, "fixture")
    assert report["added"] == 0 and report["changed_fields"]["rank_shift"] == 1
    legacy = lake.files_for(root, name)[0]
    frame.iloc[:1].drop(columns="reason").to_parquet(legacy)
    report = lake.append(root, name, frame, "fixture")
    assert report["added"] == 0 and report["changed_fields"]["legacy_identity"] == 2


def test_ambiguous_review_and_revenue_available_at(tmp_path):
    root = tmp_path / "market_data"
    bad = pd.DataFrame(
        {"symbol": "X", "announce_date": END, "status": "planned", "repurchase_shares": [10, 20]}
    )
    report = lake.append(root, "repurchase", bad, "fixture")
    assert report["held"] == 2 and len(pd.read_parquet(tmp_path / report["ambiguous_review_file"])) == 2
    data = pd.DataFrame(
        {
            "symbol": ["X"],
            "report_date": "20260630",
            "segment_name": "A",
            "segment_type": "P",
            "revenue": 1,
            "fetch_date": END,
        }
    )
    name = "revenue_composition"
    assert lake.append(root, name, data, "fixture")["added"] == 1
    assert lake.read(root, name).available_at.item() == END
    data.to_parquet(lake.files_for(root, name)[0])
    assert lake.append(root, name, data, "fixture")["added"] == 0


def test_after_midnight_fetch_does_not_suppress_next_session(tmp_path, monkeypatch):
    monkeypatch.setattr(feed, "DAILY", ("option_list",))
    calls = []

    def query(api, exchange, **kwargs):
        calls.append(exchange)
        return pd.DataFrame({"exchange": [exchange], "ts_code": [f"A.{exchange}"], "name": ["option"]})

    assert feed.update(tmp_path, END, "daily", NEXT, query)["option_list"]["added"] == 2
    coverage = {"option_list": {"state": "ok", "latest": str(NEXT)}}
    assert (
        feed.update(tmp_path, END, "daily", NEXT, query, cached_coverage=coverage)["option_list"]["state"]
        == "cached"
    )
    assert feed.update(tmp_path, NEXT, "daily", NEXT, query)["option_list"]["state"] == "ok"
    assert calls == ["SSE", "SZSE"] * 2


def test_observation_cap_and_exchange_and_nullable_prices(tmp_path):
    def provider(api, **params):
        if api == "namechange":
            return pd.DataFrame({"ts_code": ["A", "B"], "start_date": [END, NEXT], "name": "X"})
        if api == "opt_daily":
            return pd.DataFrame(
                {"trade_date": [params["trade_date"]], "ts_code": params["exchange"], "vol": 1}
            )
        if api == "fund_nav":
            return pd.DataFrame(
                {"nav_date": [END], "ann_date": [END], "ts_code": params["market"], "unit_nav": 1.0}
            )
        assert api == "fund_share"
        return pd.DataFrame({"trade_date": [END], "ts_code": "159915.SZ", "fd_share": 1})

    refresh = feed.Refresh(tmp_path, END, NEXT, 3, provider)
    refresh.days = ["20261229"]
    assert refresh.inputs("name_history")[0].symbol.tolist() == ["A"]
    assert refresh.inputs("option_daily")[0].exchange.tolist() == ["SSE", "SZSE"]
    assert refresh.inputs("fund_nav")[0].fund_code.tolist() == ["E", "O"]
    shares = refresh.inputs("etf_share_flow")[0]
    assert shares.etf_code.tolist() == ["159915.SZ"]
    assert shares.available_at.dt.date.item() == NEXT + timedelta(days=1)
    assert "etf_hist" not in feed.trial_plan(["etf_share_flow"])
    assert {"etf_option_iv_surface", "share_structure", "block_deal_summary"} <= set(feed.planned("daily"))


def test_survey_page_cap_and_non_trading_dates(tmp_path):
    calls = []

    def provider(api, *, trade_date, limit, offset):
        assert api == "stk_surv" and limit == 400
        calls.append((trade_date, offset))
        count = 400 if not offset else 1
        return pd.DataFrame(
            {
                "ts_code": "000001.SZ",
                "surv_date": trade_date,
                "fund_visitors": "participant",
                "rece_org": [f"org{i + offset}" for i in range(count)],
            }
        )

    frame, origin = feed.Refresh(tmp_path, date(2026, 10, 31), NEXT, 1, provider).inputs(
        "institutional_research"
    )
    assert origin == "stk_surv.rece_org" and len(frame) == 802
    assert frame.survey_date.nunique() == 2 and frame.institution.str.startswith("org").all()
    assert calls[-1] == ("20261031", 400)


def test_history_surveys_quarantine_unknown_org_without_names(tmp_path):
    from types import SimpleNamespace

    from scripts.fulla_supplement_history import backfill_supplements

    source = tmp_path / "market_data"
    source.mkdir()

    def provider(api, **params):
        return pd.DataFrame(
            {
                "ts_code": ["A", "B"],
                "surv_date": params["trade_date"],
                "rece_org": ["Company", None],
                "fund_visitors": "private",
            }
        )

    result = backfill_supplements(
        source, SimpleNamespace(call=provider), END, END, NEXT, ["institutional_research"]
    )[0]
    assert result["status"] == "ok" and result["added_rows"] == result["missing_org_rows"] == 1
    held = pd.read_parquet(tmp_path / result["review_files"][0])
    assert held.symbol.item() == "B" and "private" not in str(held)


def test_portfolio_revisions_use_real_announcement_dates(tmp_path):
    from qdata.api import DataQuery, open_client
    from scripts.fulla_snapshot import build

    source = tmp_path / "market_data"
    name = "fund_portfolio"
    positions = pd.DataFrame(
        {
            "fund_code": "F",
            "symbol": "A",
            "date": "2026-06-30",
            "ann_date": ["2026-07-18", "2026-08-20"],
            "shares": [23.0, 51.0],
        }
    )
    assert lake.append(source, name, positions, "test")["added"] == 2
    assert lake.append(source, name, positions.iloc[::-1], "test")["added"] == 0
    with pytest.raises(ValueError, match="predates"):
        lake.append(source, name, positions.assign(ann_date="2026-05-30"), "test")
    reader = open_client(tmp_path, snapshot=build(tmp_path, source, minimum=1))
    assert reader.query(DataQuery(name, knowledge_time="2026-07-01")).data.empty
    assert reader.query(DataQuery(name, knowledge_time="2026-07-20")).data.shares.item() == 23
    assert reader.query(DataQuery(name, knowledge_time="2026-08-21")).data.shares.item() == 51


def test_separate_same_day_reports_and_buyback_periods(tmp_path):
    reports = pd.DataFrame({"symbol": "A", "broker": "B", "pub_date": END, "title": ["one", "two"]})
    buybacks = pd.DataFrame(
        {
            "symbol": "A",
            "announce_date": END,
            "status": "done",
            "end_date": [END, END - timedelta(days=3), None],
        }
    )
    for name, records in [("analyst_report", reports), ("repurchase", buybacks)]:
        assert lake.append(tmp_path, name, records, "test")["added"] == len(records)
        assert lake.append(tmp_path, name, records.iloc[::-1], "test") == {
            "state": "ok",
            "held": 0,
            "added": 0,
        }


def test_legacy_event_comparison_keeps_each_rows_known_fields(tmp_path):
    root = tmp_path / "market_data"
    folder = root / "events" / "dragon_tiger_detail"
    folder.mkdir(parents=True)
    old = pd.DataFrame(
        {
            "symbol": "X",
            "date": END,
            "broker": ["A", None],
            "type": "buy",
            "reason": [None, "prior"],
            "buy_amount": [10, 11],
        }
    )
    old.to_parquet(folder / "legacy.parquet")
    new = pd.DataFrame(
        {
            "symbol": "X",
            "date": END,
            "broker": ["A", "B", "C"],
            "type": "buy",
            "reason": ["later", "prior", "later"],
            "buy_amount": [20, 21, 22],
        }
    )
    report = lake.append(root, "dragon_tiger_detail", new, "fixture")
    assert report["changed_fields"] == {"legacy_identity": 2}
    assert report["added"] == 1
    assert pd.read_parquet(next(folder.glob("extra_*.parquet"))).broker.item() == "C"


@pytest.mark.parametrize("kind", ["unchanged", "missing", "revised", "new"])
def test_quiet_express_needs_matching_prior_control(tmp_path, kind):
    name = "performance_express"
    anchor = END - timedelta(days=62)
    old = pd.DataFrame(
        [{"symbol": "600000.SH", "announce_date": anchor, "period": "2026-09-30", "net_profit": 70}]
    )
    assert lake.append(tmp_path, name, old, "test")["added"] == 1

    def query(api, **params):
        assert api == "express_vip"
        if params["start_date"] != anchor.strftime("%Y%m%d") or kind == "missing":
            return pd.DataFrame()
        rows = [
            {
                "ts_code": "600000.SH",
                "ann_date": anchor.strftime("%Y%m%d"),
                "end_date": "20260930",
                "n_income": 71 if kind == "revised" else 70,
            }
        ]
        if kind == "new":
            rows.append(dict(rows[0], ts_code="600001.SH", ann_date=END.strftime("%Y%m%d")))
        return pd.DataFrame(rows)

    report = feed.update(tmp_path, END, "weekly", NEXT, query, datasets=[name])[name]
    if kind == "new":
        assert report["state"] == "ok" and report["added"] == 1
    elif kind == "unchanged":
        assert report["state"] == "checked" and report["verified_prior"] == str(anchor)
        assert report["window_rows"] == 0
    else:
        assert report["state"] == "empty"
    assert len(lake.read(tmp_path, name)) == 1 + int(kind == "new")


@pytest.mark.parametrize("cap", [1000, 2000])
def test_fund_share_pages_at_lower_limit_and_rejects_partial_overlap(tmp_path, cap):
    codes = [f"{i:06}.SH" for i in range(2031)]
    data = pd.DataFrame({"trade_date": "20261229", "ts_code": codes, "fd_share": 3})

    def fetch(api, trade_date, limit=cap, offset=0):
        assert api == "fund_share" and trade_date == "20261229"
        return data.iloc[offset:offset + limit]

    def load_shares():
        refresh = feed.Refresh(tmp_path, END, NEXT, 3, fetch)
        refresh.days = ["20261229"]
        return refresh.inputs("etf_share_flow")[0]

    assert len(load_shares()) == 2031
    data.loc[2030, "ts_code"] = codes[20]
    with pytest.raises(ValueError, match="inconsistent fund_share pages"):
        load_shares()
