from datetime import date

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import fulla_backfill_sample as sample
from scripts import fulla_verified_fields as vf
from scripts import fulla_verified_filings as fi
from scripts.fulla_maintenance import run_maintenance

START = date(2024, 3, 1)
STOP = date(2024, 3, 31)
IDENTITY = {"symbol": "000001.SZ", "report_date": STOP, "pub_date": date(2024, 4, 26)}
BASE = {"ts_code": "000001.SZ", "ann_date": "20240426", "end_date": "20240331"}
INCOME = dict(**IDENTITY, report_type="1", net_profit=6, operating_revenue=10, eps=0.4, diluted_eps=0.3)


class Client:
    def __init__(self):
        self.rows = {
            "income_vip": [
                dict(
                    **BASE,
                    report_type=1,
                    basic_eps=0.4,
                    diluted_eps=0.3,
                    n_income=6,
                    revenue=10,
                    credit_impa_loss=-2,
                    ebit=4,
                    ebitda=7,
                )
            ],
            "balancesheet_vip": [
                dict(
                    **BASE,
                    report_type="1",
                    goodwill=4,
                    total_assets=19,
                    total_liab=8,
                    total_share=5000,
                    use_right_assets=5,
                )
            ],
            "cashflow_vip": [
                dict(**BASE, report_type=1, n_cashflow_act=4, n_cashflow_inv_act=-2, recp_tax_rends=1)
            ],
            "fina_indicator_vip": [
                dict(
                    **BASE,
                    eps=0.4,
                    dt_eps=0.3,
                    assets_to_eqt=2.1,
                    basic_eps_yoy=11,
                    profit_dedt=3,
                    or_yoy=2,
                    netprofit_yoy=99,
                    ebit=4,
                    ebitda=7,
                )
            ],
            "index_dailybasic": [
                {"ts_code": "000001.SH", "trade_date": "20240301", "pe": 12, "pb": 1.1, "pe_ttm": 13}
            ],
            "fx_daily": [{"ts_code": "USDCNH.FXCM", "trade_date": "20240301", "bid_close": 7.21}],
        }
        self.calls = []

    def pages(self, api, **kwargs):
        self.calls.append((api, kwargs))
        if api in fi.FIELDS:
            assert kwargs["period"] == "20240331"
            assert set(fi.FIELDS[api].split(",")) <= set(kwargs["fields"].split(","))
        else:
            assert kwargs["start_date"] == "20240301"
        return pd.DataFrame(self.rows[api])


def write(root, name, *rows):
    path = root / "core" / f"{name}.parquet"
    path.parent.mkdir(exist_ok=True)
    pd.DataFrame(list(rows)).to_parquet(path, index=False)
    return path


def test_filing_window_evidence_cache_and_idempotence(tmp_path):
    client = Client()
    paths = {
        "financial_balance": dict(**IDENTITY, report_type="1", total_assets=19, total_liabilities=8),
        "financial_income": INCOME,
        "income_detailed": {k: v for k, v in INCOME.items() if k != "report_type"},
        "goodwill": dict(**IDENTITY, goodwill=4),
        "finance_indicators": dict(**IDENTITY, eps=0.4, eps_diluted=0.3, ebitda=8.0),
        "cashflow_detailed": dict(**IDENTITY, operating_cf=4, investing_cf=-2),
    }
    for name, row in paths.items():
        write(tmp_path, name, row)
    result = run_maintenance(tmp_path, "verified_filings", START, STOP, client)
    assert len(result) == 6 and len(client.calls) == 4
    assert all(r["added_rows"] == 0 and r["rows_after"] == r["rows_before"] == 1 for r in result)

    def row(name):
        return pd.read_parquet(tmp_path / "core" / f"{name}.parquet").iloc[0]

    assert row("financial_balance").right_of_use_assets == 5
    inc = row("financial_income")
    assert inc.credit_impairment_loss == -2 and inc.net_profit_cut == 3 and inc.total_shares == 5000
    assert inc.operating_revenue_yoy == 2 and "net_profit_yoy" not in inc
    assert inc["_credit_impairment_loss_source"] == "income_vip.credit_impa_loss"
    assert row("income_detailed").ebitda == 7
    assert row("finance_indicators").ebitda == 8 and row("finance_indicators").revenue == 10
    assert row("cashflow_detailed").tax_refund_cash == 1 and row("goodwill").net_profit == 6
    repeated = run_maintenance(tmp_path, "verified_filings", START, STOP, client)
    assert all(r["filled_values"] == 0 and r["replaced_files"] == [] for r in repeated)


@pytest.mark.parametrize(
    "change",
    [
        {"f_ann_date": "20240427"},
        {"ts_code": "000002.SZ"},
        {"report_type": 2},
        {"revenue": 9},
        {"basic_eps": None, "diluted_eps": None, "n_income": None},
        {"credit_impa_loss": np.inf},
    ],
)
def test_rejects_other_scope_or_incomplete_evidence(change):
    client = Client()
    client.rows["income_vip"][0].update(change)
    got = fi.FilingFields(START, STOP, client).candidates("income_detailed", pd.DataFrame([INCOME]))
    assert got["credit_impairment_loss"][0].isna().all()


def test_ambiguous_and_duplicate_keys():
    client = Client()
    client.rows["income_vip"].append({**client.rows["income_vip"][0], "credit_impa_loss": 1})
    engine = fi.FilingFields(START, STOP, client)
    assert engine.candidates("financial_income", pd.DataFrame([INCOME, INCOME])) == {}
    result = engine.candidates("financial_income", pd.DataFrame([INCOME]))
    assert all(x[0].isna().all() for x in result.values())


def test_wrong_source_period_is_fatal(tmp_path):
    client = Client()
    client.rows["income_vip"][0]["end_date"] = "20231231"
    paths = [
        write(tmp_path, "cashflow_detailed", dict(**IDENTITY, operating_cf=4, investing_cf=-2)),
        write(tmp_path, "financial_income", INCOME),
    ]
    before = [p.read_bytes() for p in paths]
    with pytest.raises(ValueError, match="fiscal period"):
        vf.run(tmp_path, "verified_filings", START, STOP, client)
    assert [p.read_bytes() for p in paths] == before


def test_quotes_and_window(tmp_path):
    bond = write(
        tmp_path,
        "bond_yield",
        *[
            {"date": d, "yield_us_10y": 3.0, "yield_us_2y": 3.25, "yield_us_spread_10_2": v}
            for d, v in [("2024-02-29", None), ("2024-03-01", None), ("2024-03-04", 1.5)]
        ],
    )
    ix = write(
        tmp_path,
        "index_spot",
        {"date": "2024-03-01", "close": 105, "pre_close": 100, "change": 5},
        {"date": "2024-03-04", "close": 105, "pre_close": 100, "change": 9},
    )
    fx = write(tmp_path, "currency_exchange_rate", {"date": START, "usd_cny": 7.01})
    val = write(tmp_path, "index_valuation", {"date": START, "index_code": "000001.SH", "pe": 12, "pb": 1.1})
    result = vf.run(tmp_path, "verified_quotes", START, STOP, Client())
    assert sum(r["filled_values"] for r in result) == 4
    rates = pd.read_parquet(bond)
    assert pd.isna(rates.yield_us_spread_10_2[0])
    assert rates.yield_us_spread_10_2.tolist()[1:] == [-0.25, 1.5]
    assert rates["_yield_us_spread_10_2_source"].notna().tolist() == [False, True, False]
    assert pd.read_parquet(ix).change_pct[0] == pytest.approx(5)
    assert pd.isna(pd.read_parquet(ix).change_pct[1])
    assert pd.read_parquet(fx).usd_cnh[0] == 7.21
    assert pd.read_parquet(val).pe_ttm[0] == 13


@pytest.mark.parametrize("failure", ["code", "duplicate", "mismatch", "none"])
def test_unusable_index_observation(tmp_path, failure):
    c = Client()
    rows = c.rows["index_dailybasic"]
    path = write(tmp_path, "index_valuation", {"date": START, "index_code": "000001.SH", "pe": 12, "pb": 1.1})
    if failure == "code":
        rows[0]["ts_code"] = "000002.SH"
        with pytest.raises(ValueError, match="scope"):
            vf.run(tmp_path, "verified_quotes", START, STOP, c)
        return
    if failure == "duplicate":
        rows.append({**rows[0], "pe_ttm": 24})
    elif failure == "mismatch":
        rows[0]["pb"] = 1.2
    else:
        rows.clear()
    assert vf.run(tmp_path, "verified_quotes", START, STOP, c)[0]["filled_values"] == 0
    assert "pe_ttm" not in pq.read_schema(path).names


@pytest.mark.parametrize("middle", [[], [0], [1], [1, 0], [None]])
def test_gold_requires_unambiguous_previous_session(tmp_path, middle):
    calendar = [{"date": "20240301", "is_trading_day": 1}, {"date": "20240305", "is_trading_day": 1}]
    write(
        tmp_path, "trading_calendar", *calendar, *[{"date": "20240304", "is_trading_day": d} for d in middle]
    )
    path = write(
        tmp_path,
        "gold_price",
        {"date": "20240301", "gold_price_cny": 500},
        {"date": "20240305", "gold_price_cny": 510},
    )
    result = vf.run(tmp_path, "verified_quotes", START, STOP, Client())
    assert result[0]["filled_values"] == int(middle == [0])
    if middle == [0]:
        assert pd.read_parquet(path).gold_change_pct[1] == pytest.approx(2)


def test_lineage_prevents_overwrite_and_never_accept_storage_key():
    table = pa.table({"name": pa.nulls(2), "_name_source": ["old", None]})
    mask = pd.Series([True, True])
    report = {"filled": {}, "methods": {}}
    out = vf.enrich(table, "block_trade", mask, {"name": (pd.Series(["a", "b"]), "new")}, report)
    assert out["name"].to_pylist() == [None, "b"]
    assert out["_name_source"].to_pylist() == ["old", "new"]
    with pytest.raises(ValueError, match="Invalid field"):
        vf.enrich(table, "block_trade", mask, {"symbol": (pd.Series(["a", "b"]), "new")}, report)
    with pytest.raises(ValueError, match="alignment"):
        vf.enrich(table, "block_trade", mask, {"name": (pd.Series(["a"]), "new")}, report)


def test_sample_groups_only_copy_needed_inputs():
    files = [
        "core/" + n + ".parquet"
        for n in ["stock_daily", "trading_calendar", "financial_balance", "gold_price"]
    ]
    groups = sample.plan(["verified_quotes", "verified_filings"], START, STOP, files)
    assert groups["verified_filings"] == sorted(files[1:3])
    assert groups["verified_quotes"] == sorted([*files[:2], files[3]])


@pytest.mark.parametrize("dtype", ["Int64", "string", "Float32"])
def test_stale_extension_metadata_cannot_change_new_doubles(tmp_path, dtype):
    path = tmp_path / "core" / "bond_yield.parquet"
    path.parent.mkdir()
    df = pd.DataFrame(
        {
            "date": [START],
            "yield_us_10y": [2.25],
            "yield_us_2y": [1.0],
            "yield_us_spread_10_2": pd.Series([pd.NA], dtype=dtype),
        }
    )
    df.to_parquet(path, index=False)
    result = vf.run(tmp_path, "verified_quotes", START, STOP, Client())[0]
    assert pd.read_parquet(path).yield_us_spread_10_2[0] == 1.25
    assert result["remaining_null"] == {"yield_us_spread_10_2": 0}
    part = [{"path": "core"}]
    target = path.with_name("data.parquet")
    path.rename(target)
    vf.verify_payload(tmp_path, part, result)
    data = pd.read_parquet(target)
    data["yield_us_spread_10_2"] = data["yield_us_spread_10_2"].astype("string")
    data.to_parquet(target, index=False)
    with pytest.raises(ValueError, match="type"):
        vf.verify_payload(tmp_path, part, result)
    data.drop(columns="_yield_us_spread_10_2_source").to_parquet(target, index=False)
    with pytest.raises(ValueError, match="coverage"):
        vf.verify_payload(tmp_path, part, result)


def test_existing_large_string_and_legacy_values():
    old = pa.table({"name": pa.array(["old", None], type=pa.large_string())})
    result = vf.enrich(
        old,
        "block_trade",
        pd.Series([True, True]),
        {"name": (pd.Series(["ignore", "new"]), "feed")},
        {"filled": {}, "methods": {}},
    )
    assert result["name"].to_pylist() == ["old", "new"] and result["name"].type == pa.large_string()


@pytest.mark.parametrize("eligible", [True, False])
def test_snapshot_replay_reports_coverage_separately_and_never_changes_base(tmp_path, eligible):
    source = tmp_path / "market_data"
    (source / "daily").mkdir(parents=True)
    pd.DataFrame(
        {"date": [START], "yield_us_10y": [4.3], "yield_us_2y": [4 if eligible else None]}
    ).to_parquet(source / "daily" / "bond_yield.parquet", index=False)
    files = sample.fulla_snapshot.inventory(source)[1]
    doc = {"snapshot_id": "sealed", "metadata": {"fulla_files": files}}
    groups = sample.plan(["verified_quotes"], START, STOP, files)
    report = sample.replay(tmp_path, doc, groups, START, STOP, STOP, Client())
    item = report["groups"]["verified_quotes"]
    assert item["complete"] and item["coverage_improved"] == eligible
    assert item["filled_values"] == int(eligible)
    assert item["tables"][0]["remaining_null"]["yield_us_spread_10_2"] == int(not eligible)
    assert not report["publishable"] and sample.fulla_snapshot.inventory(source)[1] == files


@pytest.mark.parametrize("fault", ["timeout", "repeat", "forbidden", "bad_page"])
def test_retry_only_genuine_timeouts_from_first_page_without_reusing_any_old_rows(fault):
    from types import SimpleNamespace

    import requests

    from scripts.fulla_backfill import TushareBackfillClient

    row = Client().rows["cashflow_vip"][0]
    calls = []

    def page(**kwargs):
        limit, offset = kwargs["limit"], kwargs["offset"]
        calls.append((limit, offset))
        if limit == 500 and offset == 0:
            return pd.DataFrame([{**row, "recp_tax_rends": 2}] * 500)
        if fault == "forbidden":
            raise requests.Timeout("权限 denied")
        if fault == "bad_page":
            raise RuntimeError("unclassified failure")
        if limit == 500 or fault == "repeat":
            raise requests.Timeout("read timeout")
        return pd.DataFrame([row])

    client = TushareBackfillClient(pro=SimpleNamespace(cashflow_vip=page), max_retries=1, min_interval_sec=0)
    if fault == "timeout":
        checked = fi._page(client, "cashflow_vip", "20240331")
        assert checked.recp_tax_rends.tolist() == [1]
    else:
        expected = {"repeat": TimeoutError, "forbidden": PermissionError, "bad_page": RuntimeError}
        with pytest.raises(expected[fault]):
            fi._page(client, "cashflow_vip", "20240331")
    assert calls == [(500, 0), (500, 500)] + ([(250, 0)] if fault in {"timeout", "repeat"} else [])
