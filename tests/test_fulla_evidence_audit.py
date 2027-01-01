import json
from datetime import date

import duckdb
import pandas as pd
import pytest

from scripts.fulla_evidence_audit import ETF, HALTS, IV, inspect_evidence


def audit(tmp_path, records, missing=()):
    parts = {}
    tables = {n: {} for n in [*records, *missing]}
    for name, frames in records.items():
        files = []
        for n, frame in enumerate(frames if isinstance(frames, list) else [frames]):
            file = tmp_path / f"{name}_{n}.parquet"
            pd.DataFrame(frame).to_parquet(file, index=False)
            files.append(str(file))
        parts[name] = files
    catalog = tmp_path / "inspect.duckdb"
    with duckdb.connect(str(catalog)):
        pass
    with duckdb.connect(str(catalog), read_only=True, config={"threads": 1, "memory_limit": "128MB"}) as db:
        for _ in range(2):
            inspect_evidence(db, tables, parts, parts.__getitem__)
        assert not db.execute("show tables").fetchall()
    encoded = json.dumps(tables, allow_nan=False)
    assert "PRIVATE" not in encoded
    return {n: table["evidence"] for n, table in tables.items() if "evidence" in table}


def test_surface_reconciles_each_underlying_before_counting_whole_days(tmp_path):
    data = {
        "option_stats": {
            "date": [20261201, 20261201, 20261202, 20261203, 20261204, 20261205, 20261205, 20261206],
            "underlying_code": ["PRIVATE", "B", "A", "A", "A", "A", "A", "A"],
        },
        IV: {
            "date": [
                "2026-12-01",
                "20261201",
                "20261202",
                "20261203",
                "20261203",
                "20261204",
                "20261205",
                "20261206",
                None,
            ],
            "underlying_code": ["PRIVATE", "B", "C", "A", "A", "A", "A", "A", "A"],
            "atm_iv": [0.2, 0.3, 0.3, 0.2, 0.3, 0.0, 0.2, float("inf"), 0.1],
        },
    }
    info = audit(tmp_path, data)[IV]
    assert info["rows"] == 9 and info["reference_rows"] == 8
    assert info["expected_sessions"] == 6 and info["observed_sessions"] == 6
    assert info["covered_sessions"] == 1 and info["covered_keys"] == 2 and info["expected_keys"] == 7
    assert info["first_covered"] == info["last_covered"] == "2026-12-01"
    for k in (
        "missing_keys",
        "extra_keys",
        "duplicate_keys",
        "duplicate_reference_keys",
        "nonpositive_iv",
        "nonfinite_iv",
        "invalid_key_rows",
    ):
        assert info[k] == 1 and k in info["issues"]


def test_share_evidence_enforces_announcement_receipt_and_calendar_floors(tmp_path):
    data = {
        ETF: {
            "date": "2026-12-01",
            "ann_date": [None, "20261201", "20261205", "20261201", None, None, None],
            "available_at": [
                "2026-12-04",
                "2026-12-01",
                "2026-12-04",
                "2026-12-02",
                None,
                "bad",
                "2026-12-03",
            ],
            "_share_availability_source": [
                "snapshot_upper_bound_plus_one_day",
                "source_announcement",
                "source_announcement",
                "source_announcement",
                None,
                "PRIVATE",
                "snapshot_upper_bound_plus_one_day",
            ],
            "_share_receipt_time": [
                "2026-12-03T23:01:00+08:00",
                None,
                None,
                None,
                None,
                None,
                "2026-12-03T09:00:00+08:00",
            ],
        }
    }
    info = audit(tmp_path, data)[ETF]
    assert info["missing_announcement"] == 4 and info["observation_only"] == 2
    assert info["missing_available_at"] == 2 and info["invalid_available_at"] == 1
    assert info["before_t_plus_one"] == 1 and info["before_announcement"] == 1
    assert info["before_receipt_floor"] == 1
    assert info["evidence_types"] == {
        "source_announcement": 3,
        "snapshot_upper_bound_plus_one_day": 2,
        "observed_plus_one_day": 0,
        "other": 1,
        "unlabelled": 1,
    }


def test_halts_only_count_unique_unadjusted_same_day_trades(tmp_path):
    data = {
        HALTS: {
            "symbol": ["PRIVATE", "B", "C", "D", "E", "F", "G", "H", "I", "J"],
            "date": date(2026, 1, 5),
            "suspend_type": ["S", "S", "R", "R", "R", "R", "R", "R", "R", "R"],
            "reason": ["公告", "--"] + [None] * 8,
            "resume_date": [None, None, *["20260105"] * 6, "20260106", None],
        },
        "stock_daily": {
            "date": 20260105,
            "symbol": ["C", "D", "E", "F", "G", "G", "I"],
            "adjust": ["none", "none", "qfq", "none", "none", "none", "none"],
            "volume": [1, 0, 1, 1, 1, 1, 1],
            "close": [10.0, 20.0, 20.0, float("inf"), 20.0, 20.0, 20.0],
        },
    }
    info = audit(tmp_path, data)[HALTS]
    assert info["suspensions"] == 2 and info["with_reason"] == 1 and info["missing_reason"] == 1
    assert info["resumptions"] == 8 and info["with_resume_date"] == 7
    assert info["confirmed_resumptions"] == 1 and info["unconfirmed_resumptions"] == 5
    assert info["mismatched_resume_date"] == info["missing_resume_date"] == 1


def test_derived_dates_reject_same_day_only_for_daily_inputs(tmp_path):
    data = {
        "stock_valuation": [
            {
                "date": date(2026, 12, 2),
                "pcf_ratio": [0.0, -1.0, 2.0, float("inf"), None],
                "_pcf_ratio_source": ["derived.test"] * 4 + [None],
                "_pcf_ratio_pub_date": ["20261201", "20261202", "20261203", None, None],
                "peg_ratio": 1.1,
            },
            {"date": [date(2026, 12, 1)], "pcf_ratio": [4.0]},
        ],
        "fina_indicator": {
            "pub_date": 20261202,
            "ap_turnover": [3.0, 5.0],
            "_ap_turnover_source": "derived.test",
            "_ap_turnover_pub_date": ["20261202", "20261203"],
        },
    }
    info = audit(tmp_path, data)
    daily = info["stock_valuation"]
    pcf = daily["fields"]["pcf_ratio"]
    assert pcf["non_null"] == 5 and pcf["finite_values"] == 4
    assert pcf["same_day_disclosures"] == pcf["future_disclosures"] == 1
    assert pcf["derived_rows"] == 4 and pcf["missing_input_date"] == 1
    assert "pcf_ratio.same_day_disclosures" in daily["issues"]
    peg = daily["fields"]["peg_ratio"]
    assert peg["non_null"] == 5 and peg["future_disclosures"] is None and peg["derived_rows"] is None
    assert "peg_ratio.evidence_unavailable" in daily["issues"]
    quarterly = info["fina_indicator"]
    assert quarterly["fields"]["ap_turnover"]["same_day_disclosures"] == 1
    assert quarterly["issues"] == ["ap_turnover.future_disclosures"]


@pytest.mark.parametrize("name", [IV, ETF, HALTS, "stock_valuation", "fina_indicator"])
def test_old_schema_or_unpublished_table_never_implies_clean_evidence(tmp_path, name):
    tables = audit(tmp_path, {name: {"symbol": ["PRIVATE"]}})
    assert tables[name]["issues"]
    if name == ETF:
        assert tables[name]["evidence_types"] is None
    if name == HALTS:
        assert tables[name]["confirmed_resumptions"] is None
    assert audit(tmp_path, {}, missing=[name])[name]["issues"] == ["not_published"]


def test_old_partition_cannot_silently_pass_via_union_by_name(tmp_path):
    records = {
        "stock_valuation": [
            {
                "date": [20261205],
                "pub_date": [20261203],
                "pcf_ratio": [1.0],
                "peg_ratio": [2.0],
                "_pcf_ratio_source": "derived.test",
                "_pcf_ratio_pub_date": "20261204",
                "_peg_ratio_source": "derived.test",
                "_peg_ratio_pub_date": [None],
            },
            {"date": [20261205], "pub_date": [20261205], "pcf_ratio": [2.0], "peg_ratio": [3.0]},
        ]
    }
    result = audit(tmp_path, records)["stock_valuation"]
    counts = result["fields"]["pcf_ratio"]
    assert counts["checked_disclosures"] == 1 and counts["unattributed_values"] == 1
    assert counts["future_disclosures"] == 0 and counts["after_publication"] == 1
    assert "pcf_ratio.partial_evidence" in result["issues"]
    assert "pcf_ratio.after_publication" in result["issues"]
    assert result["fields"]["peg_ratio"]["future_disclosures"] is None


def test_aggregate_drains_the_result_and_requires_one_row():
    from scripts.fulla_evidence_audit import _one

    with duckdb.connect() as db:
        assert _one(db, "select count(*) as n from range(2)") == {"n": 2}
        db.sql("select 1").create_view("source")
        with pytest.raises(ValueError):
            _one(db, "select * from range(2)")
        assert db.execute("select * from source").fetchall() == [(1,)]
