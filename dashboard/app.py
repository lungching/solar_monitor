"""Solar monitor dashboard: is each plant within tolerance, and if not, what is wrong?

Run from the repo root, after the pipeline has written data/dashboard/:
    uv run streamlit run dashboard/app.py
"""

import os
from pathlib import Path

import metrics
import pandas as pd
import streamlit as st
from charts import Charts

EXTRACTS = Path(os.environ.get("SOLAR_DASHBOARD_DATA", Path(__file__).resolve().parents[1] / "data" / "dashboard"))
TABS = ["Overview", "Hardware", "Panels", "Data"]
TAB_FOR = {"Inverters": "Hardware", "Combiners": "Hardware", "Trackers": "Hardware",
           "Panels": "Panels", "Data": "Data"}
ICON = {
    metrics.OK: ("green", ":material/check_circle:"),
    metrics.WATCH: ("orange", ":material/warning:"),
    metrics.PROBLEM: ("red", ":material/error:"),
}
DATE = st.column_config.DateColumn(format="MMM D, YYYY")
MWH = st.column_config.NumberColumn(format="%.1f")

st.set_page_config(page_title="Solar monitor", page_icon=":material/solar_power:", layout="wide")


@st.cache_data
def load(name: str, modified: float) -> pd.DataFrame:
    """`modified` is part of the cache key, so a pipeline run shows up on the next refresh."""
    data = pd.read_parquet(EXTRACTS / f"{name}.parquet")
    for column in data.columns.intersection(["local_date", "start_local", "end_local"]):
        data[column] = pd.to_datetime(data[column])
    return data


def extract(name: str) -> pd.DataFrame:
    path = EXTRACTS / f"{name}.parquet"
    if not path.exists():
        st.error(f"No data yet: {path} is missing. Run the pipeline to create it.")
        st.stop()
    return load(name, path.stat().st_mtime)


def for_system(name: str, system_id: int) -> pd.DataFrame:
    data = extract(name)
    return data[data.system_id == system_id].drop(columns="system_id")


def all_units(system_id: int) -> pd.DataFrame:
    trackers = for_system("trackers_daily", system_id).rename(columns={"tracker": "unit"})
    units = pd.concat([for_system("units_daily", system_id), trackers.assign(unit_type="Tracker")], ignore_index=True)
    return metrics.with_tolerance(units)


def between(data: pd.DataFrame, start, end) -> pd.DataFrame:
    return data[data.local_date.between(pd.Timestamp(start), pd.Timestamp(end))]


@st.cache_data
def overall_status(system_id: int, modified: float) -> str:
    return metrics.worst(metrics.checks(for_system("performance_daily", system_id), all_units(system_id)))


def go_to(tab: str, unit: str | None = None) -> None:
    st.session_state.tab = tab
    if unit:
        st.session_state.unit = unit


def open_selected_problem(labels: list[str]) -> None:
    opened = st.session_state.get("opened", 0)
    rows = st.session_state[f"problems_{opened}"].selection.rows
    if rows:
        st.session_state.opened = opened + 1  # a new key next time, so the row comes back unselected
        go_to("Hardware", labels[rows[0]])


def as_table(data: pd.DataFrame, **config) -> None:
    with st.expander("Show as a table"):
        st.dataframe(data, hide_index=True, column_config=config)


# Controls ---------------------------------------------------------------------------------

systems = extract("systems").set_index("system_id")
modified = max(p.stat().st_mtime for p in EXTRACTS.glob("*.parquet"))


def system_label(system_id: int) -> str:
    color, icon = ICON[overall_status(system_id, modified)]
    return f":{color}[{icon}] {system_id} · {systems.loc[system_id].location}"


st.title("Solar monitor")
left, right = st.columns([3, 2], vertical_alignment="bottom")
system_id = left.segmented_control(
    "Plant", list(systems.index), format_func=system_label, default=systems.index[-1], required=True, key="plant",
)
system = systems.loc[system_id]
daily_all = for_system("performance_daily", system_id)
first, last = daily_all.local_date.min().date(), daily_all.local_date.max().date()
picked = right.date_input("Period", (first, last), min_value=first, max_value=last, key=f"period_{system_id}")
if len(picked) != 2:
    st.info("Pick an end date.")
    st.stop()

daily = between(daily_all, *picked)
units = between(all_units(system_id), *picked)
hardware = units[units.unit_type != "Tracker"]
trackers = units[units.unit_type == "Tracker"]
events = for_system("annotations", system_id)
events = events[(events.start_local <= pd.Timestamp(picked[1])) & (events.end_local >= pd.Timestamp(picked[0]))]
if daily.modeled_kwh.sum() == 0:
    st.info("No usable data in this period. Pick a longer one.")
    st.stop()

mode = "dark" if st.context.theme.type == "dark" else "light"
charts = Charts(mode)
draw = lambda chart: st.altair_chart(chart, theme=None, width="stretch")  # noqa: E731

mount = "single-axis trackers" if system.mount_type == "single_axis" else "fixed tilt"
st.caption(f"{system.dc_capacity_kw:,.0f} kW DC, {system.ac_limit_kw:,.0f} kW AC, {mount}. "
           f"Status as of {picked[1]:%B %-d, %Y}.")

overview, hardware_tab, panels, data_tab = st.tabs(TABS, key="tab", on_change="rerun")

# Overview: status first, then where the energy went -----------------------------------------

with overview:
    results = metrics.checks(daily, units)
    for column, result in zip(st.columns(len(results)), results):
        color, icon = ICON[result["status"]]
        with column.container(border=True, height="stretch"):
            st.markdown(f"**{result['area']}**")
            st.badge(result["status"], icon=icon, color=color)
            st.write(result["headline"])
            st.button("See details", key=f"go_{result['area']}", type="tertiary", icon=":material/arrow_forward:",
                      on_click=go_to, args=(TAB_FOR[result["area"]],))

    total = metrics.summary(daily)
    tiles = st.columns(4)
    tiles[0].metric("Measured", f"{total['measured_mwh']:,.0f} MWh",
                    help="Energy over the intervals with usable data.")
    tiles[1].metric("Lost to equipment", f"{total['equipment_mwh']:,.0f} MWh",
                    help="Expected energy the plant missed because inverters, strings, combiners or trackers "
                         "weren't working as they should.")
    tiles[2].metric("Performance index, as built", f"{total['performance_index']:.3f}",
                    help="Measured energy divided by what the model expects from a fully working plant. "
                         "1.0 means they match.")
    tiles[3].metric("Performance index, hardware-adjusted", f"{total['hardware_adjusted_index']:.3f}",
                    help="Measured energy divided by what the model expects from the equipment that was working. "
                         "This one tracks the panels.")

    problems = metrics.open_problems(units)
    st.subheader("Needs attention")
    if problems.empty:
        st.success("Every unit was healthy on its last day with data.", icon=":material/check_circle:")
    else:
        st.caption("Units that weren't healthy on their last day with data, or that stopped reporting. Select a row to open that unit.")
        st.dataframe(problems, hide_index=True, key=f"problems_{st.session_state.get('opened', 0)}",
                     selection_mode="single-row",
                     on_select=lambda: open_selected_problem(list(problems.Unit)),
                     height=min(388, 38 + 35 * len(problems)),
                     column_config={"Since": DATE, "Lost MWh": MWH})

    left, right = st.columns(2, gap="large")
    with left:
        st.subheader("Energy lost to equipment")
        losses = metrics.losses_by_cause(daily)
        if losses.empty:
            st.success("Nothing lost to equipment in this period.", icon=":material/check_circle:")
        else:
            draw(charts.losses(losses))
    with right:
        st.subheader("Measured against expected")
        monthly = metrics.monthly_index(daily)
        if len(monthly) > 1:
            st.caption("Dashed line at 1.00: the plant made exactly what the model expects.")
            draw(charts.monthly_index(monthly))
            as_table(monthly, month=st.column_config.DateColumn("Month", format="MMM YYYY"))
        else:
            st.info("Pick a period of at least two months to see the trend.")

# Hardware -------------------------------------------------------------------------------

with hardware_tab:
    st.subheader("Energy lost by month")
    by_month = metrics.monthly_losses(daily)
    if by_month.empty:
        st.success("Nothing lost to equipment in this period.", icon=":material/check_circle:")
    else:
        draw(charts.monthly_losses(by_month))
        as_table(by_month.pivot(index="month", columns="cause", values="mwh").reset_index(),
                 month=st.column_config.DateColumn("Month", format="MMM YYYY"))

    st.subheader("One unit")
    names = units[["unit_type", "unit"]].drop_duplicates()
    choices = {metrics.unit_label(t, u): (t, u) for t, u in zip(names.unit_type, names.unit)}
    worst = metrics.worst_units(units)
    if st.session_state.get("unit") not in choices:
        st.session_state.unit = worst.Unit.iloc[0] if len(worst) else next(iter(choices))
    chosen = st.selectbox("Unit", list(choices), key="unit", width=320)
    unit_type, unit = choices[chosen]
    rows = units[(units.unit_type == unit_type) & (units.unit == unit)].sort_values("local_date")
    rows = rows.assign(status=rows.day_status.map(lambda s: metrics.STATUS[s][1]))
    has_data = rows.day_status.map(lambda s: metrics.STATUS[s][0]).ne("No data").any()
    if has_data:
        draw(charts.unit_loss(rows))
    runs = metrics.status_runs(rows, bridge_gaps=True)
    runs = runs[~runs.state.isin(["Healthy", "No data"])].sort_values("start", ascending=False)
    if not has_data:
        st.warning(f"{chosen} sent no usable readings in this period, so its state is unknown.",
                   icon=":material/warning:")
    elif runs.empty:
        st.success(f"{chosen} was healthy the whole period.", icon=":material/check_circle:")
    else:
        with st.expander(f"History of {chosen} ({len(runs)})"):
            st.dataframe(runs[["status", "start", "last", "days", "mwh"]], hide_index=True, column_config={
                "status": "Status", "start": st.column_config.DateColumn("From", format="MMM D, YYYY"),
                "last": st.column_config.DateColumn("To", format="MMM D, YYYY"), "days": "Days",
                "mwh": st.column_config.NumberColumn("Lost MWh", format="%.1f")})

    left, right = st.columns([3, 2], gap="large")
    with left:
        st.subheader("Every inverter and combiner" if len(trackers) else "Every inverter")
        draw(charts.unit_grid(metrics.status_runs(hardware).sort_values("unit_type", ascending=False, kind="stable")))
    with right:
        st.subheader("Units that lost the most")
        st.dataframe(worst, hide_index=True, column_config={"Lost MWh": MWH})
        if len(trackers):
            st.subheader("Tracker blocks")
            st.caption("Energy lost to trackers pointing away from the rest of the plant.")
            draw(charts.block_losses(metrics.block_losses(trackers)))

# Panels ---------------------------------------------------------------------------------

with panels:
    st.subheader("Panel output with equipment faults removed")
    index = metrics.daily_panel_index(daily)
    if len(index) < 10:
        st.info("Pick a period with at least 10 clear days to see the trend.")
    else:
        limits = events[events.source == "ac_power"]
        outside = int((~index.hardware_adjusted_index.between(0.6, 1.3)).sum())
        st.caption("Each dot is a day; the line is the last 30 days. "
                   f"Dashed: the typical day, {index.hardware_adjusted_index.median():.2f}. "
                   "Dark or half-covered days are left out."
                   + (" Shaded: known inverter events the adjustment doesn't cover yet, listed on the Data tab."
                      if len(limits) else "")
                   + (f" {outside} days fall outside the chart." if outside else ""))
        draw(charts.panel_index(index, limits, index.hardware_adjusted_index.median()))
        as_table(index, local_date=st.column_config.DateColumn("Date", format="MMM D, YYYY"),
                 hardware_adjusted_index=st.column_config.NumberColumn("Day", format="%.3f"),
                 trend=st.column_config.NumberColumn("Last 30 days", format="%.3f"))

    st.subheader("Same month, year over year")
    repeated = metrics.year_over_year(metrics.monthly_index(daily))
    if repeated.empty:
        st.info("This needs the same month in two years, and the period has none.")
    else:
        st.caption("Comparing the same month cancels the season. A drop between years can mean wear, dirt or sensor drift.")
        draw(charts.year_over_year(repeated))

# Data -----------------------------------------------------------------------------------

with data_tab:
    st.subheader("How much daylight had usable data")
    use = metrics.daylight_use(daily)
    draw(charts.daylight_use(use))
    as_table(use.pivot(index="month", columns="use", values="share").reset_index(),
             month=st.column_config.DateColumn("Month", format="MMM YYYY"))

    st.subheader("Known events")
    if events.empty:
        st.write("None in this period.")
    else:
        st.dataframe(events[["start_local", "end_local", "note"]], hide_index=True, row_height=80, height=38 + 80 * len(events), column_config={
            "start_local": st.column_config.DatetimeColumn("From", format="MMM D, YYYY HH:mm", width="small"),
            "end_local": st.column_config.DatetimeColumn("To", format="MMM D, YYYY HH:mm", width="small"),
            "note": st.column_config.TextColumn("What happened", width="large")})

    st.subheader("Inverters against the revenue meter")
    meter = between(for_system("reconciliation_daily", system_id), *picked)
    if meter.empty:
        st.write("No comparison: this plant's meter readings aren't usable.")
    else:
        st.caption(f"Median {meter.inverter_to_meter_ratio.median():.3f}. Slightly above 1 is expected: the meter "
                   "sits after the transformer and cables.")
        draw(charts.reconciliation(meter))
