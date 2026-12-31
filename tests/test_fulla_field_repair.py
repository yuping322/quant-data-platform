from datetime import date

import pandas as pd
import pytest

from scripts import fulla_field_repair as repair

FIRST = date(2025, 1, 1)
LAST = date(2025, 12, 31)


def _file(tmp_path, name, columns, rows):
    layer = "daily" if name in {"daily_basic", "stock_valuation"} else "quarterly"
    folder = tmp_path / layer / name
    folder.mkdir(exist_ok=True, parents=True)
    target = folder / "sample.parquet"
    pd.DataFrame(rows, columns=columns.split()).to_parquet(target, index=False)
    return target


def _statement(tmp_path, name, key, rows):
    _file(tmp_path, name, "symbol report_date pub_date report_type " + key, rows)


def _valuations(tmp_path, days):
    _file(tmp_path, "daily_basic", "symbol date total_mv", [("A", day, 1) for day in days])
    return _file(
        tmp_path,
        "stock_valuation",
        "symbol date pub_date market_cap pe_ttm",
        [("A", day, day, 10000, 20.0) for day in days],
    )


def test_trailing_and_asof_revision_do_not_change_past(tmp_path):
    # Q1 TTM = 150 + 1000 - 50. The next filing corrects only the annual leg.
    _statement(
        tmp_path,
        "financial_cashflow",
        "operating_cf",
        [
            ("A", "2024-03-31", "2024-04-28", "1", 50),
            ("A", "2024-12-31", "2025-03-20", "1", 1000),
            ("A", "2025-03-31", "2025-04-25", "1", 150),
            ("A", "2025-03-31", "2025-04-25", "2", 9999),
            ("A", "2024-12-31", "2025-04-26", "1", 1150),
            ("A", "2025-06-30", "2025-07-20", "1", 999),
            ("B", "2025-06-30", "2025-07-21", "1", 999),
        ],
    )
    _statement(
        tmp_path,
        "financial_income",
        "net_profit_parent",
        [
            ("A", "2023-03-31", "2023-04-21", 1, 20),
            ("A", "2023-12-31", "2024-03-20", 1, 100),
            ("A", "2024-03-31", "2024-04-23", 1, 20),
            ("A", "2024-12-31", "2025-03-20", 1, 120),
            ("A", "2025-03-31", "2025-04-25", 1, 25),
            ("A", "2025-03-31", "2025-05-12", 1, -90),
        ],
    )
    path = _valuations(tmp_path, ["2025-04-26", "2025-03-20", "2025-04-25", "2025-04-28", "2025-07-21"])
    (report,) = repair.run(tmp_path, FIRST, LAST)
    data = pd.read_parquet(path)
    assert report["filled"] == {"pcf_ratio": 3, "peg_ratio": 3}
    assert data.loc[[0, 2, 3], "pcf_ratio"].tolist() == pytest.approx([10000 / 1100, 10, 8])
    assert data.loc[[0, 2, 3], "peg_ratio"].tolist() == pytest.approx([0.8, 1, 0.8])
    assert data.loc[[1, 4], ["pcf_ratio", "peg_ratio"]].isna().all().all()
    assert data.loc[0, "_pcf_ratio_pub_date"] == date(2025, 4, 25)
    assert data.loc[0, "_peg_ratio_source"] == repair.METHODS["peg_ratio"]
    original = path.read_bytes()
    (second,) = repair.run(tmp_path, FIRST, LAST)
    assert not second["replaced_files"]
    assert path.read_bytes() == original


def test_unconfirmed_units_disputes_missing_disclosures_and_out_of_window(tmp_path):
    _statement(
        tmp_path,
        "financial_cashflow",
        "operating_cf",
        [
            ("A", "2024-12-31", "2025-03-20", 1, 100),
            ("A", "2024-12-31", None, 1, 400),
            ("A", "2024-12-31", "2025-03-28", 1, 800),
            ("A", "2024-12-31", "2025-03-28", 1, 900),
            ("A", "2024-12-31", "2025-03-30", 1, 0),
        ],
    )
    days = ["2025-03-" + str(i) for i in range(21, 32)]
    path = _valuations(tmp_path, days)
    data = pd.read_parquet(path)
    data.loc[2, "market_cap"] = 1
    data.loc[3, "pcf_ratio"] = 76
    data.loc[4, "pub_date"] = None
    data.loc[5, "symbol"] = "B"
    data.to_parquet(path, index=False)
    repair.run(tmp_path, date(2025, 3, 22), LAST)
    result = pd.read_parquet(path)
    assert result.pcf_ratio.dropna().to_dict() == {1: 100, 3: 76, 6: 100, 7: 100}
    assert pd.isna(result.loc[3, "_pcf_ratio_source"])


def _ap_inputs(tmp_path):
    _statement(
        tmp_path,
        "financial_balance",
        "accounts_payable",
        [
            ("A", "2024-12-31", "2025-03-09", "1", 10),
            ("A", "2025-03-31", "2025-04-09", "1", 35),
            ("A", "2025-06-30", "2025-07-13", "1", 30),
            ("A", "2025-06-30", "2025-07-15", "1", 40),
        ],
    )
    _statement(
        tmp_path,
        "financial_income",
        "operating_cost",
        [
            ("A", "2025-06-30", "2025-07-13", "1", 60),
            ("A", "2025-06-30", "2025-07-13", "2", 900),
        ],
    )
    return _file(
        tmp_path,
        "fina_indicator",
        "symbol report_date pub_date ap_turnover unrelated",
        [
            ("A", "2025-06-30", "2025-07-12", None, "keep"),
            ("A", "2025-06-30", "2025-07-13", None, "keep"),
            ("A", "2025-06-30", "2025-07-15", None, "keep"),
            ("A", "2025-06-30", "2025-07-16", 9, "keep"),
        ],
    )


def test_payables_annual_opening_and_contemporaneous_versions(tmp_path):
    path = _ap_inputs(tmp_path)
    (report,) = repair.run(tmp_path, FIRST, LAST)
    assert report["filled"] == {"ap_turnover": 2}
    result = pd.read_parquet(path)
    assert result.ap_turnover.dropna().tolist() == pytest.approx([3, 2.4, 9])
    assert result.unrelated.eq("keep").all()
    assert result.loc[2, "_ap_turnover_pub_date"] == date(2025, 7, 15)


def test_incremental_uses_indicators_own_publication_day(tmp_path):
    path = _ap_inputs(tmp_path)
    _valuations(tmp_path, ["2025-07-13"])
    day = date(2025, 7, 13)
    (report,) = repair.run(tmp_path, day, day, incremental=True, tables={"fina_indicator"})
    assert report["filled"] == {"ap_turnover": 1}
    assert pd.read_parquet(path).ap_turnover.dropna().to_dict() == {1: 3, 3: 9}


def test_no_history_or_failed_readback_does_not_mutate(tmp_path, monkeypatch):
    path = _valuations(tmp_path, ["2025-07-13"])
    original = path.read_bytes()
    (report,) = repair.run(tmp_path, FIRST, LAST)
    assert not report["replaced_files"]
    assert path.read_bytes() == original
    _statement(
        tmp_path,
        "financial_cashflow",
        "operating_cf",
        [
            ("A", "2024-12-31", "2025-03-20", "1", 250),
        ],
    )
    indicator = _ap_inputs(tmp_path)
    initial = indicator.read_bytes()
    write = repair.pq.write_table

    def corrupt(table, target, **kwargs):
        if target.name == "1.parquet":
            table = table.slice(0, 0)
        write(table, target, **kwargs)

    monkeypatch.setattr(repair.pq, "write_table", corrupt)
    with pytest.raises(ValueError, match="readback"):
        repair.run(tmp_path, FIRST, LAST)
    assert indicator.read_bytes() == initial and path.read_bytes() == original


def test_new_files_allowlist_protects_sealed_shards(tmp_path):
    path = _ap_inputs(tmp_path)
    sealed = path.with_name("sealed.parquet")
    initial = path.read_bytes()
    sealed.write_bytes(initial)
    assert not repair.run(tmp_path, FIRST, LAST, incremental=True, new_files=set())
    (report,) = repair.run(tmp_path, FIRST, LAST, incremental=True, new_files={path})
    assert report["filled"]["ap_turnover"] == 2
    assert report["replaced_files"] == ["quarterly/fina_indicator/sample.parquet"]
    assert sealed.read_bytes() == initial
