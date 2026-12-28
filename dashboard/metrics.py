"""Calculations behind the dashboard: plain pandas, no Streamlit, so they can be tested."""

import pandas as pd

# Equipment losses in fct_performance_daily, in the fixed order charts use.
CAUSES = {
    "inverters_off_kwh": "Inverters or modules off",
    "strings_missing_kwh": "Strings or combiners down",
    "tracker_control_kwh": "All trackers off target",
    "tracker_misalignment_kwh": "Single trackers or blocks off target",
    "power_limit_kwh": "Output limited",
}

# Every day_status in the health marts, as a state the grid can color and a plain label.
STATUS = {
    "healthy": ("Healthy", "Healthy"),
    "tracking": ("Healthy", "Tracking"),
    "strings_down": ("Reduced", "Strings down"),
    # The fault is the combiner's or module's, which has its own row; the inverter is running.
    "combiners_down": ("Healthy", "Running, combiners down"),
    "module_down": ("Healthy", "Running, module off"),
    "idle": ("Healthy", "Idle, inverter off"),
    # Amber even when it costs a lot: a limit is usually set on purpose (decision 32).
    "output_limited": ("Reduced", "Output limited"),
    "partly_off": ("Reduced", "Off part of the day"),
    "down": ("Reduced", "Reduced output"),
    "misaligned": ("Reduced", "Off target"),
    "block_event": ("Reduced", "Block off target"),
    "off": ("Off", "Off"),
    "dead": ("Off", "Never worked in the data"),
    "stuck": ("Off", "Stuck"),
    "not_expected": ("No data", "No data"),
    "no_data": ("No data", "No data"),
}

UNIT_TYPES = ["Inverter", "Module", "Combiner", "Tracker"]

EXCLUSIONS = {
    "usable_intervals": "Used",
    "low_sun_intervals": "Sun too low",
    "inputs_incomplete_intervals": "Sensor data missing",
    "measured_incomplete_intervals": "Inverter data missing",
    "outage_intervals": "Known outage",
}


# A unit without data for this many days, while others of its type report, is silent.
SILENT_DAYS = 1

# A tracker that lost less than this in a day was within tolerance: trackers drift past the
# 10-degree limit for a few minutes on most days. About 1% of a 9068 tracker's daily energy.
TRACKER_MIN_LOST_KWH = 1.0


def with_tolerance(units: pd.DataFrame) -> pd.DataFrame:
    """Units with trackers' negligible pointing errors counted as tracking."""
    minor = (
        units.day_status.isin(["misaligned", "block_event", "stuck"])
        & (units.lost_kwh.fillna(0) < TRACKER_MIN_LOST_KWH)
    )
    return units.assign(day_status=units.day_status.mask(minor, "tracking"))


def unit_label(unit_type: str, unit: str) -> str:
    number = unit.split("_")[-1]
    return f"{unit_type} {number.lstrip('0') if '.' not in number and '-' not in number else number}"


def ratio(numerator: float, denominator: float) -> float:
    return numerator / denominator if denominator else float("nan")


def summary(daily: pd.DataFrame) -> dict:
    """Totals over the period. Indexes are ratios of energy sums, not means of ratios."""
    total = daily[["measured_kwh", "modeled_kwh", "modeled_available_kwh"]].sum()
    return {
        "measured_mwh": total.measured_kwh / 1000,
        "expected_mwh": total.modeled_kwh / 1000,
        "equipment_mwh": (total.modeled_kwh - total.modeled_available_kwh) / 1000,
        "performance_index": ratio(total.measured_kwh, total.modeled_kwh),
        "hardware_adjusted_index": ratio(total.measured_kwh, total.modeled_available_kwh),
    }


def losses_by_cause(daily: pd.DataFrame) -> pd.DataFrame:
    """MWh lost per cause. Causes the system can't have (trackers on a fixed plant) drop out."""
    lost = daily[list(CAUSES)].sum() / 1000
    out = pd.DataFrame({"cause": [CAUSES[c] for c in lost.index], "mwh": lost.to_numpy()})
    out["share"] = out.mwh / (daily.modeled_kwh.sum() / 1000)
    return out[out.mwh.abs() > 0.05].reset_index(drop=True)


def _month(daily: pd.DataFrame) -> pd.Series:
    return daily.local_date.dt.to_period("M").dt.to_timestamp()


def monthly_losses(daily: pd.DataFrame) -> pd.DataFrame:
    by_month = daily.groupby(_month(daily).rename("month"))
    sums = by_month[[*CAUSES, "modeled_kwh"]].sum().reset_index()
    out = sums.melt(["month", "modeled_kwh"], list(CAUSES), "column", "kwh")
    out["cause"] = out.column.map(CAUSES)
    out["mwh"] = out.kwh / 1000
    out["share"] = out.kwh / out.modeled_kwh.where(out.modeled_kwh > 0)
    present = losses_by_cause(daily).cause
    return out[out.cause.isin(present)][["month", "cause", "mwh", "share"]].reset_index(drop=True)


def monthly_index(daily: pd.DataFrame) -> pd.DataFrame:
    """Both indexes per month, for months with at least 10 days that have energy."""
    used = daily[daily.modeled_kwh > 0]
    sums = used.groupby(_month(used).rename("month")).agg(
        measured=("measured_kwh", "sum"), modeled=("modeled_kwh", "sum"),
        available=("modeled_available_kwh", "sum"), days=("local_date", "size"),
    )
    sums = sums[sums.days >= 10]
    return pd.DataFrame({
        "As built": sums.measured / sums.modeled,
        "Hardware-adjusted": sums.measured / sums.available,
    }).reset_index()


def daily_panel_index(daily: pd.DataFrame, window: str = "30D") -> pd.DataFrame:
    """Hardware-adjusted index per day and over a trailing window, weighted by energy.

    Dim or half-covered days give a noisy ratio, so days under 30% of the median day's
    expected energy, or with under half the daylight usable, are left out.
    """
    energy = daily.modeled_kwh
    bright = daily[(energy >= 0.3 * energy.median()) & (daily.usable_fraction >= 0.5)]
    out = bright.sort_values("local_date").set_index("local_date")
    rolling = out[["measured_kwh", "modeled_available_kwh"]].rolling(window, min_periods=10).sum()
    out["trend"] = rolling.measured_kwh / rolling.modeled_available_kwh
    return out.reset_index()[["local_date", "hardware_adjusted_index", "trend"]]


def year_over_year(monthly: pd.DataFrame) -> pd.DataFrame:
    """Hardware-adjusted index for calendar months seen in more than one year."""
    out = monthly.assign(year=monthly.month.dt.year.astype(str), number=monthly.month.dt.month)
    repeated = out.groupby("number").year.transform("nunique") > 1
    out = out[repeated].sort_values(["number", "year"])
    out["name"] = out.month.dt.strftime("%b")
    return out[["name", "number", "year", "Hardware-adjusted"]].reset_index(drop=True)


def status_runs(units: pd.DataFrame, bridge_gaps: bool = False) -> pd.DataFrame:
    """Consecutive days with the same status, collapsed to one row per run.

    With bridge_gaps, days without data don't end a run.
    """
    rows = units.sort_values(["unit_type", "unit", "local_date"])
    if bridge_gaps:
        rows = rows[rows.day_status.map(lambda s: STATUS[s][0]) != "No data"]
    unit = [rows.unit_type, rows.unit]
    changed = (
        rows.day_status.ne(rows.groupby(unit).day_status.shift())
        | (rows.groupby(unit).local_date.diff().ne(pd.Timedelta(days=1)) & (not bridge_gaps))
    )
    runs = rows.groupby(["unit_type", "unit", changed.cumsum().rename("run")], as_index=False).agg(
        day_status=("day_status", "first"), start=("local_date", "min"), last=("local_date", "max"),
        days=("local_date", "size"), mwh=("lost_kwh", lambda s: s.sum() / 1000),
    )
    runs["end"] = runs["last"] + pd.Timedelta(days=1)
    runs["state"] = runs.day_status.map(lambda s: STATUS[s][0])
    runs["status"] = runs.day_status.map(lambda s: STATUS[s][1])
    runs["label"] = [unit_label(t, u) for t, u in zip(runs.unit_type, runs.unit)]
    return runs.drop(columns="run")


def silent_since(units: pd.DataFrame) -> pd.Series:
    """Units without data for the last SILENT_DAYS that others of their type reported,
    and the first day of that silence. Their state is unknown, which isn't healthy."""
    graded = units[units.day_status.map(lambda s: STATUS[s][0]) != "No data"]
    last = units[["unit_type", "unit"]].drop_duplicates().merge(
        graded.groupby(["unit_type", "unit"], as_index=False).local_date.max(), how="left")
    newest = last.groupby("unit_type").local_date.transform("max")
    silent = last[newest.notna() & ~(last.local_date > newest - pd.Timedelta(days=SILENT_DAYS))]
    since = (silent.local_date + pd.Timedelta(days=1)).fillna(units.local_date.min())
    return pd.Series(since.to_numpy(), index=pd.MultiIndex.from_frame(silent[["unit_type", "unit"]]))


def open_problems(units: pd.DataFrame) -> pd.DataFrame:
    """Units not healthy on the last day they were graded, or silent, and since when.

    `since` is the first day after the unit was last healthy; days without data in
    between don't end a problem.
    """
    silent = silent_since(units)
    found = [{"Unit": unit_label(*key), "Status": "Not reporting", "Since": since, "Lost MWh": float("nan")}
             for key, since in silent.items()]
    graded = units[units.day_status.map(lambda s: STATUS[s][0]) != "No data"]
    for (unit_type, unit), rows in graded.sort_values("local_date").groupby(["unit_type", "unit"]):
        bad = rows.day_status.map(lambda s: STATUS[s][0]) != "Healthy"
        if not bad.iloc[-1] or (unit_type, unit) in silent.index:
            continue
        healthy = rows[~bad]
        current = rows[rows.local_date > healthy.local_date.iloc[-1]] if len(healthy) else rows
        found.append({
            "Unit": unit_label(unit_type, unit), "Status": STATUS[rows.day_status.iloc[-1]][1],
            "Since": current.local_date.iloc[0], "Lost MWh": current.lost_kwh.sum() / 1000,
        })
    out = pd.DataFrame(found, columns=["Unit", "Status", "Since", "Lost MWh"])
    return out.sort_values("Lost MWh", ascending=False, ignore_index=True)


def worst_units(units: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    rows = units.assign(
        problem=units.day_status.map(lambda s: STATUS[s][0]).isin(["Reduced", "Off"])
    ).groupby(["unit_type", "unit"], as_index=False).agg(
        mwh=("lost_kwh", lambda s: s.sum() / 1000), days=("problem", "sum"))
    rows = rows[rows.mwh > 0.05].nlargest(n, "mwh")
    return pd.DataFrame({
        "Unit": [unit_label(t, u) for t, u in zip(rows.unit_type, rows.unit)],
        "Lost MWh": rows.mwh.to_numpy(), "Days with a problem": rows.days.to_numpy(),
    })


def block_losses(trackers: pd.DataFrame) -> pd.DataFrame:
    """Energy each tracker block lost per week by pointing away from the plant's median."""
    week = trackers.local_date.dt.to_period("W-SUN").dt.start_time.rename("week")
    out = trackers.groupby(["block", week], as_index=False).lost_kwh.sum()
    # Pointing off can dodge a neighbor's shade and gain a little; that isn't a loss.
    out["mwh"] = out.lost_kwh.clip(lower=0) / 1000
    out["week_end"] = out.week + pd.Timedelta(days=7)
    out["label"] = "Block " + out.block
    return out


def daylight_use(daily: pd.DataFrame) -> pd.DataFrame:
    sums = daily.groupby(_month(daily).rename("month"))[[*EXCLUSIONS, "daylight_intervals"]].sum().reset_index()
    out = sums.melt(["month", "daylight_intervals"], list(EXCLUSIONS), "column", "intervals")
    out["use"] = out.column.map(EXCLUSIONS)
    out["share"] = out.intervals / out.daylight_intervals
    return out[["month", "use", "share"]]


# Status by exception (decision 32) --------------------------------------------------------

OK, WATCH, PROBLEM = "In tolerance", "Watch", "Problem"
SEVERITY = [OK, WATCH, PROBLEM]

# Tolerances (decision 32). Panels: how far the last 30 days' hardware-adjusted index
# may sit below the system's own typical month before it needs a look. Against the
# system's own level, not 1.0, because each system's model has its own fixed offset.
PANEL_WATCH, PANEL_PROBLEM = 0.05, 0.10
# Data: share of daylight in the last 30 days with usable data. Low sun alone takes
# about 15%.
DATA_WATCH, DATA_PROBLEM = 0.70, 0.50


def _below(value: float, watch: float, problem: float) -> str:
    return PROBLEM if value < problem else WATCH if value < watch else OK


def unit_check(units: pd.DataFrame, unit_type: str) -> dict:
    """Problem if any unit is off, dead or stuck on its last graded day; watch if any is
    reduced or silent."""
    units = units[units.unit_type == unit_type]
    states = units.day_status.map(lambda s: STATUS[s][0])
    silent = silent_since(units).index.get_level_values("unit")
    graded = units.assign(state=states)[(states != "No data") & ~units.unit.isin(silent)]
    last = graded.sort_values("local_date").groupby("unit").last()
    off, reduced = int((last.state == "Off").sum()), int((last.state == "Reduced").sum())
    # Say what kind of fault it is: that decides who goes to fix it.
    kinds = last[last.state == "Reduced"].day_status.map(lambda s: STATUS[s][1].lower()).value_counts()
    counts = {"stuck" if unit_type == "Tracker" else "off": off, **kinds.to_dict(), "not reporting": len(silent)}
    total = units.unit.nunique()
    parts = [f"{n} {word}" for word, n in counts.items() if n]
    return {
        "area": unit_type + "s", "status": PROBLEM if off else WATCH if reduced or len(silent) else OK,
        "headline": f"{', '.join(parts)} of {total}" if parts else f"All {total} {unit_type.lower()}s healthy",
    }


def panel_check(daily: pd.DataFrame) -> dict:
    index = daily_panel_index(daily)
    trend = index.trend.dropna()
    if trend.empty:
        return {"area": "Panels", "status": WATCH, "headline": "Too few days to judge"}
    change = trend.iloc[-1] / index.hardware_adjusted_index.median() - 1
    return {
        "area": "Panels", "status": _below(change, -PANEL_WATCH, -PANEL_PROBLEM),
        "headline": f"Last 30 days {abs(change):.0%} {'below' if change < 0 else 'above'} typical",
    }


def data_check(daily: pd.DataFrame) -> dict:
    recent = daily[daily.local_date > daily.local_date.max() - pd.Timedelta(days=30)]
    share = ratio(recent.usable_intervals.sum(), recent.daylight_intervals.sum())
    return {
        "area": "Data", "status": _below(share, DATA_WATCH, DATA_PROBLEM),
        "headline": f"{share:.0%} of daylight usable, last 30 days",
    }


def checks(daily: pd.DataFrame, units: pd.DataFrame) -> list[dict]:
    """One status per part of the plant, as of the end of the period."""
    present = [t for t in UNIT_TYPES if (units.unit_type == t).any()]
    return [*[unit_check(units, t) for t in present], panel_check(daily), data_check(daily)]


def worst(results: list[dict]) -> str:
    return max((r["status"] for r in results), key=SEVERITY.index)
