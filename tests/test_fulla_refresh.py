"""Offline regressions for shared scheduling, bounded retries and immutable revisions."""

import json
from datetime import date
from graphlib import CycleError
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.providers import TushareProvider
from scripts import fulla_coverage as lake
from scripts import fulla_cycle as cycle
from scripts import fulla_status, fulla_trial
from scripts import fulla_supplement as refresh
from scripts.fulla_requirements import projections

END = date(2026, 12, 28)
NAME = "financial_income"


def seed(source, name, data):
    folder = source / ("quarterly" if name == NAME else "daily") / name
    folder.mkdir(parents=True, exist_ok=True)
    file = folder / "original.parquet"
    pd.DataFrame(data).to_parquet(file, index=False)
    return file


def calendar(source):
    seed(source, "trading_calendar", {"date": [END], "is_trading_day": [True]})


def income(source):
    return seed(
        source,
        NAME,
        {
            "symbol": ["A"],
            "report_date": ["2026-09-30"],
            "pub_date": ["2026-10-01"],
            "report_type": [1.0],
            "net_profit": [12.0],
        },
    )


def response(*codes, day="20261228"):
    return pd.DataFrame(
        {
            "ts_code": list(codes),
            "end_date": "20260930",
            "report_type": "1",
            "ann_date": day,
            "n_income": 17.0,
        }
    )


def test_daily_graph_covers_required_inputs_and_scopes_prior_month(monkeypatch):
    daily = refresh.planned("daily")
    assert len(daily) == len(set(daily))
    _, tables = projections()
    sources = set(daily) | set(lake.APIS) | set(lake.WEEKLY_EXTRA_DATASETS)
    assert {t for t, p in tables.items() if p["required"]} <= sources
    assert "theme_stock" in refresh.affected_views(["concept_list"])
    retry = {"institution_holdings": "2026-11-24"}
    state = {
        "monthly": "2026-12-05",
        "weekly": "2026-12-26",
        "wide_retry": list(retry),
        "retry_windows": retry,
        "retry_mode": "monthly",
    }
    assert fulla_status.scheduled_mode("weekly", END, state) == "daily"
    plan = refresh.refresh_plan("daily", END, retry_windows=retry, retry_only=True)
    assert list(plan) == refresh.trial_plan(list(retry))
    assert set(plan.values()) == {34}
    combined = refresh.refresh_plan("daily", END, retry_windows=retry)
    assert combined["daily_basic"] == 3 and combined["fund_portfolio"] == 34
    assert "foreign_trade" not in combined
    monkeypatch.setitem(refresh.TRIAL_PARENTS, "option_list", ("option_stats",))
    with pytest.raises(CycleError):
        refresh.planned("daily")


def test_failed_parent_does_not_emit_derived_records(tmp_path):
    calendar(tmp_path)
    calls = []

    def call(api, **kwargs):
        calls.append(api)
        raise RuntimeError("没有访问权限 secret")

    result = refresh.update(tmp_path, END, "weekly", END, call, datasets=["theme_stock", "theme_meta"])
    assert calls == ["ths_index"]
    assert result["theme_stock"] == {"state": "blocked", "blocked_by": ["concept_member"]}
    assert result["theme_meta"]["blocked_by"] == ["concept_list"]
    assert "secret" not in str(result)


def test_financial_page_checkpoint_survives_failure_and_ignores_old_pages(tmp_path, monkeypatch):
    monkeypatch.setattr(cycle, "PAGE_SIZE", 2)
    root = tmp_path / "market_data"
    old = income(root)
    before = old.read_bytes()
    calls = []

    def endpoint(ann_date, **kwargs):
        calls.append(kwargs.get("offset", 0))
        assert ann_date == "20261228"
        if len(calls) == 1:
            return response("A", "B")
        if len(calls) == 2:
            raise TimeoutError("private")
        return response("C")

    provider = TushareProvider(pro_api=SimpleNamespace(income_vip=endpoint), max_retries=1)
    first = cycle.weekly(root, END, 1, provider, datasets=[NAME])[NAME]
    assert first["appended"] == 0 and first["retry_days"] == [str(END)]
    assert "private" not in str(first)
    second = cycle.weekly(
        root,
        END,
        0,
        provider,
        datasets=[NAME],
        backlog={NAME: first["retry_days"]},
        pages={NAME: first["retry_pages"]},
    )[NAME]
    assert second["appended"] == 3 and "retry_days" not in second
    assert old.read_bytes() == before and calls == [0, 2, 2]


def test_repeated_page_is_never_accepted(tmp_path, monkeypatch):
    monkeypatch.setattr(cycle, "PAGE_SIZE", 2)
    income(tmp_path)
    provider = TushareProvider(pro_api=SimpleNamespace(income_vip=lambda **_: response("A", "B")))
    result = cycle.weekly(tmp_path, END, 1, provider, datasets=[NAME])[NAME]
    assert result["retry_days"] == [str(END)]
    assert len(lake.read(tmp_path, NAME)) == 1


def test_same_key_changes_are_auditable_and_never_overwritten(tmp_path):
    root = tmp_path / "market_data"
    original = income(root)
    incoming = pd.read_parquet(original).assign(report_type="1", net_profit=18.0)
    report = {}
    assert cycle.new_disclosures(NAME, original.parent, incoming, audit=report).empty
    assert report["changed_fields"] == {"net_profit": 1}
    assert pd.read_parquet(tmp_path / report["review_file"]).net_profit.item() == 18.0
    assert lake.read(root, NAME).net_profit.item() == 12.0
    original = seed(root, "shibor_rate", {"date": [END], "shibor_1m": [1.2]})
    changed = pd.read_parquet(original).assign(shibor_1m=2.3)
    result = lake.append(root, "shibor_rate", changed, "fixture")
    assert result["existing_key_changes"] == 1 and result["state"] == "conflict"
    assert lake.append(root, "shibor_rate", changed, "fixture") == result
    assert lake.append(root, "shibor_rate", pd.read_parquet(original), "fixture")["state"] == "ok"


def test_satisfied_daily_basic_sessions_have_no_provider_calls(tmp_path, monkeypatch):
    calendar(tmp_path)
    seed(tmp_path, "stock_daily", {"symbol": ["A"], "date": [END]})
    seed(
        tmp_path,
        "daily_basic",
        {
            "symbol": ["A"],
            "date": [END],
            "turnover_rate": [0.2],
            "turnover_rate_f": [0.3],
            "circ_mv": [100.0],
            "pb": [2.0],
        },
    )
    monkeypatch.setattr(refresh, "DAILY", ("daily_basic",))
    report = refresh.update(tmp_path, END, "daily", END, lambda *_a, **_k: pytest.fail("unnecessary call"))
    assert report["daily_basic"]["covered_sessions"] == [str(END)]
    assert report["daily_basic"]["state"] == "ok"


def test_focused_disclosure_trial_uses_only_one_announcement_day(tmp_path, monkeypatch):
    root = tmp_path / "market_data"
    calendar(root)
    income(root)
    seed(root, "stock_daily", {"symbol": ["A"], "date": [END], "close": [10.0], "adjust": ["none"]})
    calls = []

    def call(self, api, **params):
        calls.append((api, params))
        return response("B", day=params["ann_date"])

    monkeypatch.setattr(TushareProvider, "_call", call)
    fulla_trial.trial(tmp_path, disclosures=[NAME], announcement_date=date(2026, 12, 25))
    assert calls == [("income_vip", {"ann_date": "20261225"})]
    report = json.loads((tmp_path / "trial.json").read_text())
    assert report["tables"] == {NAME: 2} and not report["supplement"]
    assert len(lake.read(root, NAME)) == 1


def test_verified_group_fallback_and_ignored_security_filter(tmp_path):
    codes = [f"{i:06}.SZ" for i in range(4001)]
    seed(
        tmp_path,
        "stock_info",
        {
            "symbol": codes,
            "fetch_date": END,
            "_source": "stock_basic",
            "delist_date": ["2024-01-01"] + [None] * 4000,
        },
    )

    def provider_for(fn):
        return TushareProvider(pro_api=SimpleNamespace(income_vip=fn), max_retries=1)

    requested = []

    def endpoint(ann_date, ts_code):
        requested.extend(ts_code.split(","))
        return response(ts_code.split(",")[0])

    provider = provider_for(endpoint)
    prefix = provider.fetch(
        cycle.ProviderRequest(
            dataset=NAME,
            start=END,
            end=END,
            instruments=(codes[0],),
            parameters={"include_revision_flag": True},
        )
    ).data
    requested.clear()
    data = cycle.split_disclosure(provider, NAME, END, tmp_path, prefix)
    assert requested == codes and len(data) == 41
    bad = provider_for(lambda **_: response("OTHER"))
    with pytest.raises(ValueError, match="Incomplete"):
        cycle._grouped_disclosure(bad, NAME, END, codes, prefix)
    with pytest.raises(ValueError, match="Missing original"):
        cycle._grouped_disclosure(provider, NAME, END, codes[:1], prefix.assign(symbol="OTHER"))


def test_cached_unverified_and_denied_feeds_review_without_same_day_retry():
    items = {
        "a": {"state": "failed", "error": "permission", "rows": 1},
        "b": {"state": "blocked", "blocked_by": ["a"], "rows": 2},
        "c": {"state": "unverified", "freshness": "stale", "rows": 3},
        "d": {"state": "failed", "error": "TimeoutError", "rows": 4},
        "e": {"state": "blocked", "blocked_by": ["a", "d"], "rows": 5},
    }
    health = fulla_status.classify(items)
    assert health["retry"] == ["d", "e"] and set(health["review"]) == set(items)


def test_old_audits_with_vendor_date_and_unknown_vintage(tmp_path):
    name = "audit_opinion"
    row = {"symbol": ["A"], "report_date": ["2025-12-31"], "opinion_type": ["clean"]}
    old = seed(tmp_path, name, dict(row, ann_date=["2026-03-01"]))
    current = pd.DataFrame(dict(row, announce_date=["2026-03-01"]))
    assert lake.append(tmp_path, name, current, "fina_audit")["added"] == 0
    pd.DataFrame(row).to_parquet(old, index=False)
    out = lake.append(tmp_path, name, current, "fina_audit")
    assert out["added"] == 1 and out["unverified_archive_dates"] == 1 and out["state"] == "conflict"


def test_pledge_actual_release_is_distinct_from_end_of_term(tmp_path):
    from scripts.fulla_optional import normalize_pledge

    raw = pd.DataFrame(
        {
            "ts_code": ["A", "B"],
            "ann_date": "20260201",
            "end_date": "20270101",
            "release_date": [None, "20261103"],
            "holder_name": "Holder",
            "pledgor": "Bank",
            "pledge_amount": 2.0,
            "p_total_ratio": 22,
        }
    )
    frame = normalize_pledge(raw)
    assert frame.columns.is_unique and pd.isna(frame.release_date.iloc[0])
    assert frame.pledgee.eq("Bank").all() and frame.pledgor.eq("Holder").all()
    for name in ["stock_pledge_detail", "equity_pledge"]:
        assert lake.append(tmp_path, name, frame, "pledge_detail")["added"] == 2
        assert lake.append(tmp_path, name, frame, "pledge_detail")["added"] == 0
        assert lake.read(tmp_path, name).release_date.iloc[1] == date(2026, 11, 3)


def test_held_dependencies_stay_visible_without_repeating_unchanged_conflicts():
    report = fulla_status.classify(
        {
            "news_raw": {"state": "conflict", "rows": 10},
            "concept_sentiment": {"state": "blocked", "blocked_by": ["news_raw"], "rows": 14},
        }
    )
    assert not report["retry"] and len(report["review"]) == 2
