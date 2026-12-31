from types import SimpleNamespace

import pandas as pd
import pytest
from kernel_fixtures import binding, daily_frame, publish_daily, service_with

from qdata.catalog import Catalog
from qdata.cli.main import EXIT_FAILED, EXIT_OK, EXIT_USAGE, main
from qdata.ingestion import IngestionService
from qdata.providers import ProviderRegistry, ProviderRequest, TushareProvider, merge_sources

DAY = "2025-01-02"


@pytest.mark.parametrize("granularity", ["day", "year"])
def test_instrument_scope_reaches_provider_and_protects_existing_snapshot(tmp_path, granularity):
    service = service_with(tmp_path, {"stock_daily::fixture.price": {DAY: daily_frame(DAY)}})
    provider = service.providers.get("fixture.price")
    fetch = provider.fetch
    seen = []

    def capture(request):
        seen.append(request)
        return fetch(request)

    provider.fetch = capture
    plan = service.plan(
        ["stock_daily"],
        start=DAY,
        end=DAY,
        instruments=("000001", "600000"),
        partition_granularity=granularity,
    )
    receipt = service.run(plan)
    assert seen[0].instruments == ("000001", "600000")
    assert seen[0].parameters["instruments"] == ["000001", "600000"]
    assert receipt.snapshot_id
    with pytest.raises(ValueError, match="fresh root"):
        service.run(plan)
    assert service.catalog.current_snapshot() == receipt.snapshot_id


def test_preflight_rejects_unavailable_routes_before_opening_destination(tmp_path):
    def attempt(name, source):
        return main(
            [
                "--root",
                str(tmp_path),
                "ingest",
                name,
                "--source",
                source,
                "--dry-run",
                "--start",
                DAY,
                "--end",
                DAY,
            ]
        )

    assert attempt("trading_calendar", "free") == EXIT_USAGE
    assert attempt("stock_daily", "free") == EXIT_USAGE
    assert attempt("goodwill", "all") == EXIT_USAGE
    assert not list(tmp_path.iterdir())
    assert attempt("option_stats", "free") == EXIT_OK


def test_replay_verifies_input_and_preserves_partition(tmp_path):
    source = tmp_path / "input"
    publish_daily(source, [DAY], with_calendar=False)
    catalog = Catalog(source, read_only=True)
    original = catalog.current_snapshot()
    target = tmp_path / "replay"

    def replay(destination):
        return main(
            [
                "--root",
                str(destination),
                "ingest",
                "stock_daily",
                "--source",
                "snapshot",
                "--from-root",
                str(source),
            ]
        )

    assert replay(source) == EXIT_USAGE
    assert replay(target) == EXIT_OK
    out = Catalog(target, read_only=True)
    assert out.snapshot_partition_values(out.current_snapshot(), "stock_daily") == [DAY]
    assert catalog.current_snapshot() == original
    path = next(source.glob("canonical/**/data.parquet"))
    path.write_bytes(path.read_bytes() + b"changed")
    assert replay(tmp_path / "corrupt") == EXIT_FAILED
    assert not (tmp_path / "corrupt/snapshots/CURRENT").exists()


def test_statement_period_and_revisions_keep_distinct_publications(tmp_path):
    flags = [0, 1, 1, 1]

    def income(**params):
        assert params["period"] == "20250930" and "ann_date" not in params
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ"] * 4,
                "ann_date": ["20251020"] * 3 + ["20251021"],
                "end_date": ["20250930"] * 4,
                "n_income": [100, 200, 200, 300],
                "update_flag": flags,
            }
        )

    registry = ProviderRegistry()
    provider = TushareProvider(pro_api=SimpleNamespace(income_vip=income), max_retries=1)
    spec = next(b for b in provider.capabilities() if b.dataset == "financial_income")
    registry.register(spec.source_id, provider)
    service = IngestionService(tmp_path, providers=registry)
    service.register_contracts()
    service.register_bindings((spec,))
    period = "2025-09-30"
    request = ProviderRequest(spec.dataset, parameters={"report_period": period})
    data = provider.fetch(request).data
    assert sorted(data.net_profit) == [200, 300]
    assert data.attrs["resolved_revisions"] == 1
    assert service.run(service.plan([spec.dataset], start=period, end=period)).snapshot_id
    flags[0] = 1
    assert provider.fetch(request).data.attrs["unresolved_rows"] == 2
    receipt = service.run(service.plan([spec.dataset], start=period, end=period, mode="full"))
    assert not receipt.snapshot_id and receipt.failed


def test_source_labels_are_not_value_conflicts():
    a = daily_frame(DAY).assign(_source="a")
    b = daily_frame(DAY, close=11).assign(_source="b")
    result = merge_sources(
        [(binding("stock_daily", "a"), a), (binding("stock_daily", "b"), b)], ("symbol", "date", "adjust")
    )
    assert result.data._source.eq("a").all()
    fields = {c["field"] for c in result.conflicts}
    assert "close" in fields and "_source" not in fields


@pytest.mark.parametrize("reverse", [True, False])
def test_same_flag_sparse_copy_needs_a_real_covering_record(reverse):
    from qdata.providers._disclosures import resolve_revisions

    data = pd.DataFrame(
        [
            ("covered", 0, 10, None),
            ("covered", 0, 10, 2),
            ("competing", 0, 10, None),
            ("competing", 0, 11, 2),
            ("complementary", 0, None, 2),
            ("complementary", 0, 10, None),
            ("unknown", None, 10, None),
            ("unknown", 0, 10, 2),
            ("revised", 1, 10, None),
            ("revised", 0, 10, 2),
        ],
        columns=["symbol", "_revision_flag", "assets", "cash"],
    )
    clean, held, resolved = resolve_revisions(data.iloc[::-1] if reverse else data, ["symbol"])
    assert resolved == 2
    assert clean.set_index("symbol").loc["covered", "cash"] == 2
    assert pd.isna(clean.set_index("symbol").loc["revised", "cash"])
    assert held.symbol.value_counts().to_dict() == {"competing": 2, "complementary": 2, "unknown": 2}


@pytest.mark.parametrize(
    "case", ["confirmed", "different_date", "different_value", "incomplete", "unavailable"]
)
def test_verify_sparse_balance_against_single_filing(case):
    keys = {
        "ts_code": "600000.SH",
        "end_date": "20250930",
        "ann_date": "20251020",
        "report_type": "1",
        "update_flag": "0",
    }

    def vip(**params):
        return pd.DataFrame([dict(keys, total_assets=100), dict(keys, total_liab=70)])

    def one(**params):
        assert (params["ts_code"], params["period"], params["report_type"]) == ("600000.SH", "20250930", "1")
        if case == "unavailable":
            raise RuntimeError
        data = dict(keys, total_assets=100, total_liab=70)
        if case == "different_date":
            data.update(ann_date="20251021")
        if case == "different_value":
            data.update(total_assets=110)
        if case == "incomplete":
            data.pop("total_liab")
        return pd.DataFrame([data])

    provider = TushareProvider(pro_api=SimpleNamespace(balancesheet_vip=vip, balancesheet=one), max_retries=1)
    data = provider.fetch(ProviderRequest("financial_balance", start="20251020")).data
    if case == "confirmed":
        assert data.attrs["confirmed_filings"] == 1
        assert data.total_assets.item() == 100 and data.total_liabilities.item() == 70
    else:
        assert len(data) == 2 and data.attrs["unresolved_rows"] == 2


@pytest.mark.parametrize(
    "case", ["match", "wrong_symbol", "no_notice", "later", "amount", "different", "parent"]
)
def test_independent_balance_requires_same_dated_filing_and_exact_values(monkeypatch, case):
    from qdata.providers.eastmoney import EastMoneyF10Provider

    row = {
        "ts_code": "600000.SH",
        "ann_date": "20261030",
        "end_date": "20260930",
        "update_flag": "0",
        "report_type": "6" if case == "parent" else "1",
        "total_assets": 200,
        "total_liab": 150,
        "total_hldr_eqy_inc_min_int": 50,
    }
    copies = pd.DataFrame([dict(row, total_share=15), dict(row, fix_assets=18)])

    def lookup(**kwargs):
        assert {"fix_assets", "total_share", "update_flag"} <= set(kwargs["fields"].split(","))
        if case == "different":
            return copies.assign(total_share=[16, None])
        return copies.iloc[::-1].reset_index(drop=True)

    def independent(self, url, params):
        assert "600000.SH" in params["filter"] and "2026-09-30" in params["filter"]
        assert "token" not in params
        return 200, {
            "result": {
                "data": [
                    {
                        "SECUCODE": "600001.SH" if case == "wrong_symbol" else "600000.SH",
                        "REPORT_DATE": "2026-09-30",
                        "NOTICE_DATE": None if case == "no_notice" else "2026-10-30",
                        "UPDATE_DATE": "2026-11-01" if case == "later" else "2026-10-30",
                        "TOTAL_ASSETS": 200,
                        "TOTAL_LIABILITIES": 150,
                        "TOTAL_EQUITY": 50,
                        "SHARE_CAPITAL": 15,
                        "FIXED_ASSET": 19 if case == "amount" else 18,
                    }
                ]
            }
        }

    monkeypatch.setattr(EastMoneyF10Provider, "_get_json", independent)
    api = SimpleNamespace(balancesheet_vip=lambda **kw: copies, balancesheet=lookup)
    data = (
        TushareProvider(pro_api=api, max_retries=1)
        .fetch(ProviderRequest("financial_balance", start="20261030"))
        .data
    )
    if case == "match":
        assert data.attrs["confirmed_filings"] == 1
        assert data.attrs["balance_checks"][0]["public_check"] == "eastmoney.f10.financial_balance"
        assert data.total_shares.item() == 15 and data.fixed_assets.item() == 18
    else:
        assert data.attrs["unresolved_rows"] == 2 and len(data) == 2
