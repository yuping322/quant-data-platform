import io
import zipfile
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.providers.tushare_etf import TushareETFProvider
from scripts import fulla_option_evidence as iv
from scripts.fulla_coverage import read
from scripts.fulla_views import aggregate_options

DAYS = [date(2025, 3, 31), date(2025, 4, 1), date(2025, 4, 2)]
SH = [
    ("10008387.SH", "510050C2506A02500", "50ETF购6月2450A"),
    ("10008388.SH", "510050P2506A02500", "50ETF沽6月2450A"),
]
SZ = [
    ("90005287.SZ", "159919C2505M004400A", "沪深300ETF购5月4329A"),
    ("90005288.SZ", "159919P2505M004400A", "沪深300ETF沽5月4329A"),
]


def _fixture(tmp_path):
    meta = tmp_path / "meta"
    daily = tmp_path / "daily"
    meta.mkdir()
    daily.mkdir()
    pd.DataFrame({"date": DAYS, "is_trading_day": True}).to_parquet(meta / "trading_calendar.parquet")
    pd.DataFrame({"date": DAYS, "symbol": "STOCK"}).to_parquet(daily / "stock_daily.parquet")
    info = pd.DataFrame(
        {
            "ts_code": [x[0] for x in SH + SZ],
            "underlying": ["OP510050"] * 2 + ["OP159919"] * 2,
            "name": [x[2] for x in SH + SZ],
            "exchange": ["SSE"] * 2 + ["SZSE"] * 2,
            "call_put": ["C", "P"] * 2,
            "maturity_date": [date(2025, 6, 25)] * 2 + [date(2025, 5, 28)] * 2,
            "list_date": date(2025, 1, 1),
            "fetch_date": date(2026, 1, 1),
            "exercise_price": [2.45] * 2 + [4.329] * 2,
        }
    )
    info.to_parquet(meta / "option_list.parquet", index=False)
    bars = pd.concat(
        [
            pd.DataFrame(
                {
                    "date": day,
                    "ts_code": info.ts_code,
                    "close": [0.1, 0.13, 0.2, 0.18],
                    "open_interest": 4,
                    "amount": 200,
                    "volume": 3,
                }
            )
            for day in DAYS
        ],
        ignore_index=True,
    )
    bars.to_parquet(daily / "option_daily.parquet", index=False)
    aggregate_options(info, bars).to_parquet(daily / "option_stats.parquet", index=False)


def test_exchange_confirmation_partial_and_idempotent(tmp_path, monkeypatch):
    _fixture(tmp_path)
    monkeypatch.setattr(iv, "_shanghai", lambda day: SH[:1] if day == str(DAYS[1]) else SH)
    monkeypatch.setattr(iv, "_shenzhen", lambda day: SZ)
    (report,) = iv.run(tmp_path, DAYS[0], DAYS[-1])
    assert report["pending_by_day"] == {str(DAYS[1]): "exchange_coverage"}
    assert report["added_sessions"] == 2
    assert report["added_rows"] == 4
    result = read(tmp_path, iv.TABLE)
    assert set(result.date) == {DAYS[0], DAYS[-1]} and result.atm_iv.gt(0).all()
    (original,) = iv.files_for(tmp_path, iv.TABLE)
    before = original.read_bytes()

    def missing_day(day):
        assert day == str(DAYS[1])
        return SH

    monkeypatch.setattr(iv, "_shanghai", missing_day)
    (second,) = iv.run(tmp_path, DAYS[0], DAYS[-1])
    assert second["added_rows"] == 2 and second["sealed_sessions"] == 2
    assert original.read_bytes() == before
    (third,) = iv.run(tmp_path, DAYS[0], DAYS[-1])
    assert third["added_rows"] == 0 and third["pending_sessions"] == 0


def test_inconsistent_aggregates_do_not_trigger_fetch(tmp_path, monkeypatch):
    _fixture(tmp_path)
    path = tmp_path / "daily/option_stats.parquet"
    pd.read_parquet(path).assign(total_volume=999).to_parquet(path)
    monkeypatch.setattr(iv, "_shanghai", lambda day: pytest.fail("invalid panel"))
    (report,) = iv.run(tmp_path, DAYS[0], DAYS[-1])
    assert set(report["pending_by_day"].values()) == {"statistics"} and not report["added_rows"]


@pytest.mark.parametrize("title", ["50ETF购6月2500A", "50ETF购6月2450", "50ETF购7月2450A", "50ETF购6月2499A"])
def test_adjusted_original_or_unverified_strike_never_reused(tmp_path, title):
    _fixture(tmp_path)
    item = iv._contracts(tmp_path).iloc[0]
    with pytest.raises(iv.Pending):
        iv._terms(str(DAYS[0]), (*SH[0][:2], title), item)
    standard = (SH[0][0], "510050C2506M02500", "50ETF购6月2500")
    assert iv._terms(str(DAYS[0]), standard, item)["exercise_price"] == 2.5
    assert iv._terms(str(DAYS[0]), SH[0], item)["exercise_price"] == 2.45


def test_single_future_snapshot_and_wrong_bulletin_are_refused(tmp_path):
    _fixture(tmp_path)
    terms = read(tmp_path, "option_list").rename(columns={"underlying": "opt_code"})
    bars = read(tmp_path, "option_daily").rename(
        columns={"date": "trade_date", "open_interest": "oi", "volume": "vol"}
    )
    for source in (terms, terms.assign(exchange_trade_date=DAYS[0]), terms.drop(columns="fetch_date")):
        with pytest.raises(ValueError, match=r"Unresolved|Undated"):
            TushareETFProvider.option_surface_from_bars(source, bars)


def test_shenzhen_workbook_must_match_dated_json(monkeypatch):
    day = str(DAYS[0])
    data = ["1", SZ[0][0][:8], SZ[0][1], SZ[0][2], "1", "2", "3", "4", "5"]
    page = {
        "metadata": {"pageno": 1, "pagesize": 20, "recordcount": 1, "subname": day},
        "data": [
            dict(
                zip(
                    ["rowid", "hybm", "hydm", "hyjc", "delta", "theta", "gamma", "vega", "rho"],
                    data,
                    strict=True,
                )
            )
        ],
    }
    sheet = "<worksheet><sheetData>"
    for row in (["序号", "合约编码", "合约代码", "合约简称"], data):
        sheet += "<row>" + "".join("<c><is><t>" + v + "</t></is></c>" for v in row) + "</row>"
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w") as doc:
        doc.writestr("xl/worksheets/sheet1.xml", sheet + "</sheetData></worksheet>")

    def get(url, **kwargs):
        assert kwargs["txtSearchDate"] == day
        return SimpleNamespace(json=lambda: [page], content=payload.getvalue())

    monkeypatch.setattr(iv, "_get", get)
    assert iv._shenzhen(day) == SZ[:1]
    page["data"][0]["delta"] = "2"
    with pytest.raises(iv.Pending, match="SZSE_mismatch"):
        iv._shenzhen(day)
    page["metadata"]["subname"] = str(DAYS[1])
    with pytest.raises(iv.Pending, match="SZSE_date"):
        iv._shenzhen(day)


def test_sse_out_of_window_is_not_generic_master(monkeypatch):
    monkeypatch.setattr(
        iv, "_get", lambda *a, **kw: SimpleNamespace(json=lambda: {"result": [{"TRADE_DATE": "2024-01-02"}]})
    )
    with pytest.raises(iv.Pending, match="SSE_date"):
        iv._shanghai(str(DAYS[0]))


def test_transport_retry_uses_the_same_dated_query_and_never_retries_a_denied_request(monkeypatch):
    attempts = []

    def get(session, url, params):
        attempts.append(params)
        if len(attempts) < 3:
            raise iv.requests.ConnectionError()
        return "ok"

    monkeypatch.setattr(iv, "_request", get)
    monkeypatch.setattr(iv.time, "sleep", lambda seconds: None)
    assert iv._get("exchange", day="2025-03-31") == "ok"
    assert attempts == [{"day": "2025-03-31"}] * 3
    attempts.clear()

    def denied(*args):
        attempts.append(403)
        raise iv.requests.HTTPError(response=SimpleNamespace(status_code=403))

    monkeypatch.setattr(iv, "_request", denied)
    with pytest.raises(iv.requests.HTTPError):
        iv._get("exchange")
    assert attempts == [403]


def test_routine_resolves_late_contracts_from_dated_bulletins_only(tmp_path, monkeypatch):
    from scripts.fulla_views import new_surfaces

    _fixture(tmp_path)
    monkeypatch.setattr(iv, "_shanghai", lambda day: SH)
    monkeypatch.setattr(iv, "_shenzhen", lambda day: SZ)
    frame = new_surfaces(tmp_path, DAYS[0], DAYS[-1])
    assert len(frame) == 6
    assert sorted(frame.attrs["evidence_sha256"]) == list(map(str, DAYS))
    assert not iv.files_for(tmp_path, iv.TABLE)
    monkeypatch.setattr(iv, "_shenzhen", lambda day: SZ[:1] if day == str(DAYS[-1]) else SZ)
    with pytest.raises(iv.Pending, match="exchange_coverage"):
        new_surfaces(tmp_path, DAYS[0], DAYS[-1])
    assert not iv.files_for(tmp_path, iv.TABLE)


def test_routine_never_substitutes_a_conflicting_master(tmp_path, monkeypatch):
    from scripts.fulla_views import new_surfaces

    _fixture(tmp_path)
    info = read(tmp_path, "option_list").assign(fetch_date=DAYS[0])
    pd.concat([info, info.iloc[:1].assign(exercise_price=1.11)]).to_parquet(
        tmp_path / "meta/option_list.parquet", index=False
    )
    monkeypatch.setattr(iv, "_shanghai", lambda day: pytest.fail("Unexpected fallback"))
    with pytest.raises(ValueError):
        new_surfaces(tmp_path, DAYS[0], DAYS[-1])


EXPIRY = date(2025, 4, 23)
EXPIRING = [
    ("10009991.SH", "510050C2504M02450", "50ETF购4月2450"),
    ("10009992.SH", "510050P2504M02450", "50ETF沽4月2450"),
    ("90009991.SZ", "159919C2504M004329", "沪深300ETF购4月4329"),
    ("90009992.SZ", "159919P2504M004329", "沪深300ETF沽4月4329"),
]


def _expiry_fixture(tmp_path, monkeypatch):
    _fixture(tmp_path)
    info = read(tmp_path, "option_list")
    ids = [r[0] for r in EXPIRING]
    expired = info.assign(ts_code=ids, name=[r[2] for r in EXPIRING], maturity_date=EXPIRY)
    combined = pd.concat([info, expired], ignore_index=True)
    combined.to_parquet(tmp_path / "meta/option_list.parquet", index=False)
    bars = read(tmp_path, "option_daily").iloc[:4].assign(date=EXPIRY)
    bars = pd.concat([bars, bars.assign(ts_code=ids)], ignore_index=True)
    bars.to_parquet(tmp_path / "daily/option_daily.parquet", index=False)
    aggregate_options(combined, bars).to_parquet(tmp_path / "daily/option_stats.parquet", index=False)
    pd.DataFrame({"date": [EXPIRY], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet", index=False
    )
    pd.DataFrame({"date": [EXPIRY], "symbol": "STOCK"}).to_parquet(
        tmp_path / "daily/stock_daily.parquet", index=False
    )

    def report(day):
        assert day == str(EXPIRY)
        return SH

    monkeypatch.setattr(iv, "_shanghai", report)
    monkeypatch.setattr(iv, "_shenzhen", lambda day: SZ)


def test_dated_risk_omission_of_all_zero_term_quotes_matches_full_bulletin(tmp_path, monkeypatch):
    _expiry_fixture(tmp_path, monkeypatch)
    expected, _ = iv.dated_surfaces(tmp_path, [EXPIRY])
    monkeypatch.setattr(iv, "_shanghai", lambda day: SH + EXPIRING[:2])
    monkeypatch.setattr(iv, "_shenzhen", lambda day: SZ + EXPIRING[2:])
    full, _ = iv.dated_surfaces(tmp_path, [EXPIRY])
    pd.testing.assert_frame_equal(expected, full)
    monkeypatch.setattr(iv, "_shanghai", lambda day: SH)
    monkeypatch.setattr(iv, "_shenzhen", lambda day: SZ)
    old_bars = (tmp_path / "daily/option_daily.parquet").read_bytes()
    (report,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert report["complete"] and report["expiry_sessions"] == 1 and report["expiry_contracts"] == 4
    assert report["expiry_by_day"] == {str(EXPIRY): 4}
    assert report["surface_paths"]["dated_bulletins_excluding_same_day_expirations"] == 1
    assert report["added_rows"] == 2
    assert read(tmp_path, iv.TABLE).n_contracts.tolist() == [2, 2]
    assert (tmp_path / "daily/option_daily.parquet").read_bytes() == old_bars


@pytest.mark.parametrize("bad", ["partial_expiry", "live", "extra", "duplicate", "delisting", "tomorrow"])
def test_any_other_risk_discrepancy_stays_pending(tmp_path, monkeypatch, bad):
    _expiry_fixture(tmp_path, monkeypatch)
    if bad == "partial_expiry":
        monkeypatch.setattr(iv, "_shanghai", lambda day: SH + EXPIRING[:1])
    elif bad == "live":
        monkeypatch.setattr(iv, "_shanghai", lambda day: SH[:1])
    elif bad == "extra":
        monkeypatch.setattr(iv, "_shanghai", lambda day: [*SH, ("10008888.SH", *SH[0][1:])])
    elif bad == "duplicate":
        monkeypatch.setattr(iv, "_shanghai", lambda day: SH + SH[:1])
    else:
        master = read(tmp_path, "option_list")
        master.loc[4, "maturity_date"] = date(2025, 4, 24)
        if bad == "delisting":
            master.loc[4, "delist_date"] = EXPIRY
        master.to_parquet(tmp_path / "meta/option_list.parquet", index=False)
    (report,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert report["pending_by_day"] == {str(EXPIRY): "exchange_coverage"}
    assert not report["expiry_sessions"] and not iv.files_for(tmp_path, iv.TABLE)


@pytest.mark.parametrize("bad", ["missing", "no_traded_close", "wrong_total"])
def test_expiration_never_removes_a_full_panel_check(tmp_path, monkeypatch, bad):
    _expiry_fixture(tmp_path, monkeypatch)
    bars = read(tmp_path, "option_daily")
    if bad == "missing":
        bars = bars.iloc[:-1]
    elif bad == "no_traded_close":
        bars.loc[5, "close"] = None
    else:
        bars.loc[5, "volume"] += 1
    bars.to_parquet(tmp_path / "daily/option_daily.parquet", index=False)
    (report,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert report["pending_by_day"][str(EXPIRY)] == ("statistics" if bad == "wrong_total" else "bars")
    assert not report["added_rows"]


def _seed_partial(source, monkeypatch):
    _expiry_fixture(source, monkeypatch)
    data, _ = iv.dated_surfaces(source, [EXPIRY])
    original = source / "daily/etf_option_iv_surface.parquet"
    prior = data.iloc[:1].assign(_source="legacy")
    prior.to_parquet(original, index=False)
    return prior, original


def test_partial_existing_appends_only_verified_missing_keys_and_is_idempotent(tmp_path, monkeypatch):
    _, original = _seed_partial(tmp_path, monkeypatch)
    before = original.read_bytes()
    (report,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert report["complete"] and report["partial_sessions"] == report["added_sessions"] == 1
    assert report["expiry_sessions"] == report["partial_checked_rows"] == report["partial_added_rows"] == 1
    assert report["added_rows"] == 1 and not report["sealed_sessions"] and not report["partial_conflicts"]
    data = read(tmp_path, iv.TABLE)
    assert len(data) == 2 and set(data.underlying_code) == {"159919.SZ", "510050.SH"}
    assert report["evidence_sha256"].keys() == {str(EXPIRY)}
    monkeypatch.setattr(iv, "_shanghai", lambda day: pytest.fail("already reconciled"))
    (second,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert second["sealed_sessions"] == 1 and second["added_rows"] == second["partial_sessions"] == 0
    assert before == original.read_bytes()


@pytest.mark.parametrize("field", iv.SURFACE_METRICS)
def test_conflicting_existing_measurement_or_null_mask_blocks_whole_day(tmp_path, monkeypatch, field):
    old, original = _seed_partial(tmp_path, monkeypatch)
    old[field] = old[field].fillna(0) + 1
    old.to_parquet(original, index=False)
    before = original.read_bytes()
    (report,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert report["pending_by_day"] == {str(EXPIRY): "partial_conflict"}
    assert report["partial_conflicts"] == {str(EXPIRY): {field: 1}}
    assert not report["complete"] and not report["added_rows"] and not report["evidence_sha256"]
    assert iv.files_for(tmp_path, iv.TABLE) == [original] and original.read_bytes() == before


@pytest.mark.parametrize("case", ["duplicate", "unexpected", "missing", "absent_metric"])
def test_existing_invalid_keys_or_schema_do_not_publish(tmp_path, monkeypatch, case):
    old, original = _seed_partial(tmp_path, monkeypatch)
    if case == "duplicate":
        old = pd.concat([old, old], ignore_index=True)
    elif case == "unexpected":
        old["underlying_code"] = "UNKNOWN"
    elif case == "missing":
        old["underlying_code"] = None
    else:
        old = old.drop(columns=["pcr_oi"])
    old.to_parquet(original, index=False)
    (report,) = iv.run(tmp_path, EXPIRY, EXPIRY)
    assert report["pending_sessions"] == 1 and not report["added_rows"]
    assert report["pending_by_day"][str(EXPIRY)] == (
        "partial_conflict" if case == "absent_metric" else "existing_coverage"
    )
    assert iv.files_for(tmp_path, iv.TABLE) == [original]
