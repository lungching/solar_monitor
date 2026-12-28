"""Dashboard calculations on small made-up plants, and a smoke test on the real extracts."""

from pathlib import Path

import metrics
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]


def plant(days=60, measured=95.0, **columns) -> pd.DataFrame:
    data = {
        "local_date": pd.date_range("2024-01-01", periods=days), "measured_kwh": measured, "modeled_kwh": 100.0,
        "modeled_available_kwh": 95.0, "hardware_adjusted_index": measured / 95.0, "usable_fraction": 0.85,
        "usable_intervals": 34, "daylight_intervals": 40, **dict.fromkeys(metrics.CAUSES, 0.0),
    }
    return pd.DataFrame({**data, **columns})


def unit(statuses, unit_type="Inverter", name="inv_07", lost=10.0) -> pd.DataFrame:
    return pd.DataFrame({
        "unit_type": unit_type, "unit": name, "day_status": statuses, "lost_kwh": lost,
        "local_date": pd.date_range("2024-01-01", periods=len(statuses)),
    })


def test_indexes_weight_by_energy():
    daily = plant(2, measured_kwh=[50.0, 1000.0], modeled_kwh=[100.0, 1000.0], modeled_available_kwh=[50.0, 1000.0])
    total = metrics.summary(daily)
    assert total["performance_index"] == pytest.approx(1050 / 1100)
    assert total["hardware_adjusted_index"] == pytest.approx(1.0)


def test_problem_starts_after_last_healthy_day_and_survives_missing_data():
    problems = metrics.open_problems(unit(["off", "healthy", "off", "not_expected", "off", "not_expected"]))
    assert problems.Unit.tolist() == ["Inverter 7"]
    assert problems.Since[0] == pd.Timestamp("2024-01-03")
    assert problems["Lost MWh"][0] == pytest.approx(0.02)


def test_recovered_unit_is_not_a_problem():
    assert metrics.open_problems(unit(["off", "healthy"])).empty


def test_runs_split_on_missing_data_only_when_asked():
    rows = unit(["off", "not_expected", "off"])
    assert len(metrics.status_runs(rows)) == 3
    assert metrics.status_runs(rows, bridge_gaps=True).days.tolist() == [2]


def test_inverter_is_not_blamed_for_its_combiner():
    units = pd.concat([unit(["combiners_down"]), unit(["dead"], "Combiner", "2.01")])
    status = {t: metrics.unit_check(units, t)["status"] for t in ("Inverter", "Combiner")}
    assert status == {"Inverter": metrics.OK, "Combiner": metrics.PROBLEM}


def test_silent_unit_is_not_green():
    units = pd.concat([unit(["healthy"] * 20, name="inv_01"), unit(["no_data"] * 20, name="inv_02")])
    check = metrics.unit_check(units, "Inverter")
    assert (check["status"], check["headline"]) == (metrics.WATCH, "1 not reporting of 2")
    assert metrics.open_problems(units).Unit.tolist() == ["Inverter 2"]


def test_one_missed_day_is_silent():
    units = pd.concat([unit(["healthy"] * 5, name="inv_01"), unit(["healthy"] * 4 + ["no_data"], name="inv_02")])
    problems = metrics.open_problems(units)
    assert problems.Status.tolist() == ["Not reporting"]
    assert problems.Since[0] == pd.Timestamp("2024-01-05")


def test_modules_of_an_inverter_that_is_off_are_not_silent():
    units = pd.concat([unit(["healthy", "healthy"], "Module", "1.1"), unit(["healthy", "idle"], "Module", "2.1")])
    assert metrics.unit_check(units, "Module")["status"] == metrics.OK


def test_plant_that_stopped_reporting_is_a_data_problem_not_a_unit_problem():
    units = unit(["healthy"] * 5 + ["not_expected"] * 30)
    assert metrics.unit_check(units, "Inverter")["status"] == metrics.OK


def test_card_names_the_kind_of_fault():
    units = pd.concat([unit(["output_limited"], name=n) for n in ("inverter_1", "inverter_2")]
                      + [unit(["off"], "Module", "1.3"), unit(["healthy"], "Module", "1.4")])
    cards = {t: metrics.unit_check(units, t) for t in ("Inverter", "Module")}
    assert (cards["Inverter"]["status"], cards["Inverter"]["headline"]) == (metrics.WATCH, "2 output limited of 2")
    assert (cards["Module"]["status"], cards["Module"]["headline"]) == (metrics.PROBLEM, "1 off of 2")


def test_tracker_tolerance():
    minor = metrics.with_tolerance(unit(["misaligned"], "Tracker", "1.1-101", lost=0.2))
    major = metrics.with_tolerance(unit(["misaligned"], "Tracker", "1.1-101", lost=20.0))
    assert metrics.unit_check(minor, "Tracker")["status"] == metrics.OK
    assert metrics.unit_check(major, "Tracker")["status"] == metrics.WATCH


@pytest.mark.parametrize("drop, status", [(0.0, metrics.OK), (0.07, metrics.WATCH), (0.2, metrics.PROBLEM)])
def test_panels_are_judged_against_their_own_typical_day(drop, status):
    daily = plant(120, measured=110.0)  # a model offset alone is not a problem
    recent = daily.index >= 88
    daily.loc[recent, "measured_kwh"] *= 1 - drop
    daily.loc[recent, "hardware_adjusted_index"] *= 1 - drop
    assert metrics.panel_check(daily)["status"] == status


def test_every_mart_status_is_known():
    path = ROOT / "data" / "dashboard"
    if not path.exists():
        pytest.skip("no extracts; run the pipeline first")
    for name in ("units_daily", "trackers_daily"):
        assert set(pd.read_parquet(path / f"{name}.parquet").day_status) <= set(metrics.STATUS)


@pytest.mark.parametrize("system_id", [2107, 9068])
@pytest.mark.parametrize("tab", ["Overview", "Hardware", "Panels", "Data"])
def test_app_runs(system_id, tab):
    if not (ROOT / "data" / "dashboard").exists():
        pytest.skip("no extracts; run the pipeline first")
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60)
    app.session_state["plant"], app.session_state["tab"] = system_id, tab
    app.run()
    assert not app.exception


def test_opening_a_silent_unit_says_its_state_is_unknown():
    if not (ROOT / "data" / "dashboard").exists():
        pytest.skip("no extracts; run the pipeline first")
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60)
    app.session_state["plant"], app.session_state["tab"] = 9068, "Hardware"
    app.session_state["unit"] = "Tracker 1.2-136"
    app.run()
    assert not app.exception
    assert any("state is unknown" in w.value for w in app.warning)
