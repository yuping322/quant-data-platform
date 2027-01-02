from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from scripts import fulla_coverage as cache
from scripts import fulla_cycle as cycle
from scripts import fulla_derived as derived
from scripts import fulla_supplement as extra
from scripts.fulla_sessions import sessions


def test_unambiguous_provider_revision_only():
    f = pd.DataFrame(
        {
            "symbol": ["a", "a", "b", "b", "c", "c", "d"],
            "x": [1, 2, 4, 5, 7, 7, 3],
            "_revision_flag": ["0", "1", "1", "1", None, "0", "0"],
        }
    )
    rows, held, n = cycle.resolve_revisions(f, ["symbol"])
    assert rows.set_index("symbol").x.to_dict() == {"a": 2, "c": 7, "d": 3}
    assert list(held.x) == [4, 5] and n == 1
    assert "_revision_flag" not in rows
    assert len(cycle.resolve_revisions(f.drop(columns="_revision_flag"), ["symbol"])[1]) == 4


def test_legacy_single_file_and_new_shards(tmp_path):
    folder = tmp_path / "macro"
    folder.mkdir()
    old = folder / "shibor_rate.parquet"
    pd.DataFrame({"date": [date(2026, 12, 23)], "shibor_1m": [1.0]}).to_parquet(old)
    before = old.read_bytes()
    new = pd.DataFrame(
        {"date": ["20261223", "20261224", "20261225", "20261225"], "shibor_1m": [9.0, 2.0, 3.0, 4.0]}
    )
    result = cache.append(tmp_path, "shibor_rate", new, "test")
    assert result["held"] == 2 and result["added"] == 1
    assert cache.append(tmp_path, "shibor_rate", new, "test")["added"] == 0
    assert old.read_bytes() == before
    assert cache.max_day(tmp_path, "shibor_rate", "date") == date(2026, 12, 24)
    with pytest.raises(ValueError):
        cache.append(tmp_path, "shibor_rate", new.assign(date="invalid"), "test")


def test_no_incomplete_period():
    days = pd.bdate_range("2026-12-14", "2026-12-30")
    prices = pd.DataFrame(
        {
            "date": days[1:-1],
            "open": 1.0,
            "close": 3.0,
            "high": 4.0,
            "low": 0.5,
            "amount": 6.0,
            "volume": 2.0,
            "adjust": "none",
            "symbol": "a",
        }
    )
    bars = derived.periods(prices, days, date(2026, 12, 29), "symbol", "W-FRI")
    assert bars.date.tolist() == [pd.Timestamp("2026-12-25")]
    assert bars.volume.tolist() == [10.0]


def test_calendar_extension_and_pagination_protection(tmp_path):
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [date(2026, 12, 24)], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )

    def query(api, **kwargs):
        if api == "trade_cal":
            return pd.DataFrame({"cal_date": ["20261225", "20261226"], "is_open": [1, 0]})
        return pd.DataFrame({"id": range(1000)})

    f = extra.Refresh(tmp_path, date(2026, 12, 24), date(2026, 12, 25), 3, query)
    data, src = f.inputs("trading_calendar")
    cache.append(tmp_path, "trading_calendar", data, src)
    assert sessions(tmp_path, date(2026, 12, 26), None) == ["2026-12-24", "2026-12-25"]
    with pytest.raises(ValueError, match="pagination"):
        f.pages("other")


def test_coverage_classifies_stale_and_missing(tmp_path):
    cache.append(tmp_path, "shibor_rate", pd.DataFrame({"date": ["20260201"], "shibor_1m": [2.0]}), "test")
    report = cache.coverage(tmp_path, {"through": "2026-12-25"}, {}, {}, {"shibor_rate": 1})
    assert len(report) == 115 and len(cache.LEGACY) == 21
    assert report["shibor_rate"]["freshness"] == "stale"
    assert report["stock_daily"]["state"] == "not_cached"


def test_trial_cannot_publish():
    p = Path(__file__).parents[1] / ".github/workflows/fulla-trial.yml"
    assert yaml.safe_load(p.read_text())["permissions"] == {"contents": "read"}
    assert 'rclone copy "$LAKE/market_data" "$RUNNER_TEMP/' in p.read_text()
    assert "rclone sync" not in p.read_text()


def test_new_tables_do_not_rewrite_history_and_reopen_without_catalog(tmp_path):
    from scripts.fulla_snapshot import build, verify

    p = tmp_path / "market_data"
    folder = p / "macro"
    folder.mkdir(parents=True)
    pd.DataFrame({"date": [date(2026, 12, 24)], "shibor_1m": [1.0]}).to_parquet(
        folder / "shibor_rate.parquet"
    )
    first = build(tmp_path, p, minimum=1)
    cache.append(p, "shibor_rate", pd.DataFrame({"date": ["20261225"], "shibor_1m": [2.0]}), "test")
    cache.append(
        p,
        "index_components",
        pd.DataFrame({"index_code": ["index"], "symbol": ["A"], "date": ["20261225"]}),
        "test",
    )
    assert build(tmp_path, p, minimum=1) != first
    (tmp_path / "catalog").rename(tmp_path / "offline")
    assert verify(tmp_path, p, minimum=2)["rows"] == 3


def test_optional_failure_isolated_from_another_source(tmp_path, monkeypatch):
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [date(2026, 12, 25)], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )

    def api(name, **kwargs):
        if name == "suspend_d":
            raise RuntimeError("无权限 example_secret")
        if name == "daily_basic":
            return pd.DataFrame({"trade_date": ["20261225"], "ts_code": ["A"], "turnover_rate": [2.0]})
        raise ValueError("unexpected endpoint")

    monkeypatch.setattr(extra, "DAILY", ("stock_suspend", "daily_basic"))
    day = date(2026, 12, 25)
    result = extra.update(tmp_path, day, "daily", day, api)
    assert result["stock_suspend"] == {"state": "failed", "error": "permission"}
    assert result["daily_basic"]["added"] == 1
    assert cache.read(tmp_path, "daily_basic").turnover_rate.item() == 0.02
    assert extra.update(tmp_path, day, "daily", day, api, budget=-1)["daily_basic"]["state"] == "deferred"


def test_financial_projection_is_consolidated_and_dated(tmp_path):
    from scripts.fulla_views import statement_view

    folder = tmp_path / "quarterly/financial_balance"
    folder.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["a"] * 3,
            "report_type": ["1", "2", "1"],
            "report_date": ["20260930"] * 3,
            "pub_date": ["20261015", "20261015", "20261230"],
            "total_assets": [100, 20, 300],
        }
    ).to_parquet(folder / "2026.parquet")
    data = statement_view(tmp_path, "balance_detailed", date(2026, 12, 25))
    assert data.total_assets.tolist() == [100]


def test_review_survives_window_expiry_and_is_rechecked(tmp_path, monkeypatch):
    from types import SimpleNamespace

    name = "financial_balance"
    root = tmp_path / "market_data"
    folder = root / "quarterly" / name
    folder.mkdir(parents=True)
    f = pd.DataFrame(
        {
            "symbol": ["a", "a"],
            "total_assets": [123.0, 124.0],
            "pub_date": ["2026-12-21"] * 2,
            "report_date": ["2026-09-30"] * 2,
            "report_type": ["1", "1"],
        }
    )
    f.iloc[:1].assign(pub_date="2026-11-29").to_parquet(folder / "base.parquet")
    monkeypatch.setattr(cycle, "WEEKLY_EXTRA_DATASETS", [name])
    old = date(2026, 12, 21)
    provider = SimpleNamespace(fetch=lambda req: SimpleNamespace(data=f, error=None))
    assert cycle.weekly(root, old, 1, provider)[name]["conflicting_rows_held"] == 2
    provider.fetch = lambda req: SimpleNamespace(
        data=f.assign(_revision_flag=["0", "1"]) if req.start == old else pd.DataFrame(), error=None
    )
    out = cycle.weekly(root, date(2027, 1, 15), 1, provider)
    assert out[name]["revisions_resolved"] == 1
    assert out[name]["appended"] == 1
    assert cycle.weekly(root, date(2027, 1, 16), 1, provider)[name]["appended"] == 0


def test_etf_share_and_premium_use_same_date_price(tmp_path):
    (tmp_path / "meta").mkdir()
    day = date(2026, 12, 25)
    pd.DataFrame({"date": [day], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    folder = tmp_path / "daily" / "etf_hist"
    folder.mkdir(parents=True)
    pd.DataFrame({"date": [day], "etf_code": ["A"], "close": [1.2]}).to_parquet(folder / "day.parquet")

    def provider(api, **params):
        if api == "fund_nav":
            return pd.DataFrame(
                {
                    "ts_code": ["A", "B"],
                    "nav_date": ["20261225"] * 2,
                    "ann_date": ["20261226"] * 2,
                    "unit_nav": [1.0, 3.0],
                }
            )
        return pd.DataFrame({"ts_code": ["510300.SH"], "trade_date": ["20261225"], "fd_share": [22.0]})

    before = extra.Refresh(tmp_path, day, day, 3, provider)
    assert before.inputs("etf_nav_premium")[0].empty
    later = extra.Refresh(tmp_path, day, date(2026, 12, 26), 3, provider)
    assert later.inputs("etf_nav_premium")[0].premium_rate.item() == pytest.approx(0.2)
    assert later.inputs("etf_share_flow")[0].fd_share.item() == 22


def test_all_original_tables_have_a_job_and_failed_sources_stay_visible(tmp_path):
    from scripts.fulla_status import describe

    assert len(set(cache.APIS) | set(cache.WEEKLY_EXTRA_DATASETS) | cache.LEGACY) == 40
    feeds = {"through": "2026-12-25"}
    report = cache.coverage(
        tmp_path, feeds, {}, {"etf_nav_premium": {"state": "failed", "error": "permission"}}, {}
    )
    text = describe({"coverage": report, "daily": feeds, "snapshot": "test"})
    assert "0 of 115" in text and "|etf_nav_premium|failed|" in text


def test_currency_quotes_are_cny_per_unit():
    import xml.etree.ElementTree as ET

    from scripts.fulla_optional import convert_euros

    tree = ET.fromstring("""<root><day time="2026-12-24"><q currency="CNY" rate="8"/>
    <q currency="USD" rate="1.25"/><q currency="GBP" rate="0.8"/>
    <q currency="JPY" rate="160"/><q currency="HKD" rate="10"/></day></root>""")
    d = date(2026, 12, 24)
    fx = convert_euros(tree, d, d)
    assert fx.usd_cny.item() == pytest.approx(6.4)
    assert fx.jpy_cny.item() == pytest.approx(0.05)
    assert convert_euros(tree, date(2026, 12, 25), date(2026, 12, 26)).empty


def test_observed_keys_and_mixed_dates(tmp_path):
    for name, frame in (
        ("theme_meta", {"name": ["电力"], "source": ["ths_index"]}),
        (
            "institutional_research",
            {"symbol": ["a", "b"], "survey_date": ["2026-12-10", "20261211"], "institution": ["x", "y"]},
        ),
    ):
        data = pd.DataFrame(frame)
        assert cache.append(tmp_path, name, data, "test")["added"] == len(data)
        assert cache.append(tmp_path, name, data, "test")["added"] == 0
    with pytest.raises(ValueError, match="missing observation"):
        cache.append(tmp_path, "shibor_rate", pd.DataFrame({"date": ["20261223"]}), "test")


def test_calendar_keeps_units_without_guessing(tmp_path):
    from scripts.fulla_optional import calendar_values

    data = calendar_values(
        pd.DataFrame(
            {
                "date": ["20261225"],
                "country": ["中国"],
                "event": ["测试"],
                "value": ["-0.2%"],
                "fore_value": ["--"],
                "pre_value": ["3万"],
            }
        )
    )
    assert cache.append(tmp_path, "eco_calendar", data, "test")["added"] == 1
    row = cache.read(tmp_path, "eco_calendar").iloc[0]
    assert row.value == -0.2 and row.value_raw == "-0.2%"
    assert pd.isna(row.fore_value) and pd.isna(row.pre_value) and row.pre_value_raw == "3万"


@pytest.mark.parametrize("audit", [True, False])
def test_disclosed_reports_only(tmp_path, audit):
    code = "600000.SH" if audit else "000001.OF"
    field = "symbol" if audit else "fund_code"
    name = "audit_opinion" if audit else "fund_portfolio"
    listing = "stock_info" if audit else "fund_list"
    (tmp_path / "meta").mkdir()
    pd.DataFrame({field: [code], "name": ["test"]}).to_parquet(tmp_path / f"meta/{listing}.parquet")

    def query(api, **params):
        assert params["ts_code"] == code
        return pd.DataFrame(
            {
                "ts_code": [code, code],
                "ann_date": ["20261020", "20261230"],
                "end_date": ["20260930", "20260930"],
                **({"audit_result": ["a", "b"]} if audit else {"symbol": ["a", "b"], "amount": [1, 2]}),
            }
        )

    f = extra.Refresh(tmp_path, date(2026, 12, 25), date(2026, 12, 27), 10, query)
    data, origin = f.inputs(name)
    assert cache.append(tmp_path, name, data, origin)["added"] == 1
    assert cache.read(tmp_path, name)["announce_date" if audit else "ann_date"].tolist() == [
        date(2026, 10, 20)
    ]


@pytest.mark.parametrize(
    ("day", "period"), [("2026-12-25", "20260630"), ("2026-04-01", "20250630"), ("2026-05-01", "20251231")]
)
def test_revenue_queries_published_semester(tmp_path, day, period):
    def query(api, **params):
        assert api == "fina_mainbz_vip" and params["period"] == period and params["type"] == "P"
        return pd.DataFrame(
            {
                "end_date": [period],
                "ts_code": ["a"],
                "bz_item": ["b"],
                "bz_sales": [7.0],
                "curr_type": ["CNY"],
            }
        )

    f = extra.Refresh(tmp_path, date.fromisoformat(day), date.fromisoformat(day), 10, query)
    data, origin = f.inputs("revenue_composition")
    assert cache.append(tmp_path, "revenue_composition", data, origin)["added"] == 1


@pytest.mark.parametrize(
    ("mode", "seconds", "override", "expected"),
    [
        ("daily", 1201, None, "deferred"),
        ("weekly", 1201, None, "ok"),
        ("weekly", 1801, None, "deferred"),
        ("monthly", 2101, None, "ok"),
        ("monthly", 2401, None, "deferred"),
        ("monthly", 1201, 1200, "deferred"),
    ],
)
def test_supplement_time_reserve_for_wider_plans(tmp_path, monkeypatch, mode, seconds, override, expected):
    from types import SimpleNamespace

    elapsed = iter([0, seconds])
    monkeypatch.setattr(extra, "time", SimpleNamespace(monotonic=lambda: next(elapsed, seconds)))
    day = date(2026, 12, 25)
    monkeypatch.setattr(extra, "refresh_plan", lambda *args, **kwargs: {"daily_basic": 1})
    calls = []

    def api(name, **kwargs):
        calls.append(name)
        return pd.DataFrame({"trade_date": ["20261225"], "ts_code": ["A"], "turnover_rate": [2.0]})

    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [day], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    result = extra.update(tmp_path, day, mode, day, api, budget=override)
    assert result["daily_basic"]["state"] == expected
    assert bool(calls) == (expected == "ok")
