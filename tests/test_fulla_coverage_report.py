import pytest
from test_fulla_demand import sample

from scripts.fulla_baseline import baseline
from scripts.fulla_coverage_report import issues, render, row


def test_physical_coverage_review(tmp_path):
    sample(tmp_path)
    report = baseline(tmp_path)
    report["tables"]["stock_daily"]["scope"] = "private_source"
    body = render(report, 12345)
    assert body.count("| `") == len(report["tables"])
    assert "actions/runs/12345" in body and report["snapshot_sha256"] in body
    assert "必需 | daily_basic | 未发布" in body
    assert "private_source" not in body and str(tmp_path) not in body
    report["tables"]["stock_daily"]["rows"] += 1
    with pytest.raises(ValueError, match="row count mismatch"):
        render(report, 12345)
    report["projects"]["short-alpha-admission"]["review"]["required"].remove("daily_basic")
    with pytest.raises(ValueError, match="Inconsistent review"):
        render(report, 12345)
    del report["tables"]["stock_daily"]
    with pytest.raises(ValueError, match="inventory"):
        render(report, 12345)


def test_no_review_from_inventory_or_probes():
    with pytest.raises(ValueError, match="physical"):
        render({"mode": "inventory"}, 12345)


def test_group_non_contiguous_years_and_preserve_unknown_flags():
    use = {"issues": ["2018.a:absent", "2021.a:absent", "2022.a:all_null", "new_flag"]}
    assert issues(use) == "new_flag、a 缺列 2018/2021、a 整列为空 2022"
    assert row("A|B", "line\nbreak") == r"| A\|B | line break |"
