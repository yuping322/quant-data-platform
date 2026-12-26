"""Multi-source merge policy."""
from __future__ import annotations

import pandas as pd
from kernel_fixtures import binding

from qdata.providers import FieldState, merge_sources

PK = ("symbol", "date")


def _frame(**cols) -> pd.DataFrame:
    base = {"symbol": ["A", "B"], "date": ["2025-01-02"] * 2}
    base.update(cols)
    return pd.DataFrame(base)


def test_completion_order_does_not_change_the_result():
    auth = binding("stock_daily", "src.auth", role="authoritative", priority=10)
    supp = binding("stock_daily", "src.supp", role="supplement", priority=20)
    primary = _frame(close=[10.0, None])
    secondary = _frame(close=[99.0, 20.0])

    forward = merge_sources([(auth, primary), (supp, secondary)], PK)
    reversed_ = merge_sources([(supp, secondary), (auth, primary)], PK)
    pd.testing.assert_frame_equal(
        forward.data.sort_values(list(PK)).reset_index(drop=True),
        reversed_.data.sort_values(list(PK)).reset_index(drop=True),
    )


def test_supplement_fills_holes_but_never_overwrites():
    auth = binding("stock_daily", "src.auth", role="authoritative", priority=10)
    supp = binding("stock_daily", "src.supp", role="supplement", priority=20)
    result = merge_sources(
        [(auth, _frame(close=[10.0, None])), (supp, _frame(close=[99.0, 20.0]))], PK
    )
    values = dict(zip(result.data["symbol"], result.data["close"], strict=False))
    assert values["A"] == 10.0, "the authoritative value must survive"
    assert values["B"] == 20.0, "the hole must be filled"


def test_disagreement_is_recorded_as_a_conflict_and_marks_the_run_partial():
    auth = binding("stock_daily", "src.auth", role="authoritative", priority=10)
    supp = binding("stock_daily", "src.supp", role="supplement", priority=20)
    result = merge_sources(
        [(auth, _frame(close=[10.0, 20.0])), (supp, _frame(close=[99.0, 20.0]))], PK
    )
    assert result.partial
    assert len(result.conflicts) == 1
    conflict = result.conflicts[0]
    assert conflict["field"] == "close"
    assert conflict["kept"] == 10.0 and conflict["kept_source"] == "src.auth"
    assert conflict["rejected"] == 99.0 and conflict["rejected_source"] == "src.supp"


def test_float_noise_below_tolerance_is_not_a_conflict():
    auth = binding("stock_daily", "src.auth", role="authoritative", priority=10)
    supp = binding("stock_daily", "src.supp", role="supplement", priority=20)
    result = merge_sources(
        [(auth, _frame(close=[10.0, 20.0])), (supp, _frame(close=[10.0 + 1e-12, 20.0]))],
        PK,
        tolerance=1e-9,
    )
    assert not result.conflicts


def test_field_state_names_the_source_of_every_cell():
    auth = binding("stock_daily", "src.auth", role="authoritative", priority=10)
    supp = binding("stock_daily", "src.supp", role="supplement", priority=20)
    result = merge_sources(
        [(auth, _frame(close=[10.0, None])), (supp, _frame(close=[10.0, 20.0]))], PK
    )
    state = result.field_state.set_index(["symbol", "field"])
    assert state.loc[("A", "close"), "source_id"] == "src.auth"
    assert state.loc[("B", "close"), "source_id"] == "src.supp", "a filled cell belongs to the filler"
    assert set(result.field_state["state"]) <= {s.value for s in FieldState}


def test_duplicate_keys_from_a_source_are_reported_not_swallowed():
    auth = binding("stock_daily", "src.auth", role="authoritative", priority=10)
    dupes = pd.concat([_frame(close=[1.0, 2.0]), _frame(close=[3.0, 4.0])], ignore_index=True)
    result = merge_sources([(auth, dupes)], PK)
    assert result.duplicates == {"src.auth": 2}
    assert result.partial


def test_verification_only_sources_are_not_published_by_the_service(tmp_path):
    """A verification source is compared against, never merged into canonical."""
    from kernel_fixtures import daily_frame, service_with

    service = service_with(
        tmp_path,
        {
            "stock_daily::fixture.auth": {"2025-01-02": daily_frame("2025-01-02", close=10.0)},
            "stock_daily::fixture.check": {"2025-01-02": daily_frame("2025-01-02", close=77.0)},
        },
        roles={"fixture.auth": "authoritative", "fixture.check": "verification"},
    )
    receipt = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))
    assert receipt.outcomes[0].source_ids == ("fixture.auth",)
