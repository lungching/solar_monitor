"""Altair charts for the dashboard. Colors follow what a mark means, never its rank."""

import altair as alt
import pandas as pd
from metrics import CAUSES, EXCLUSIONS

THEMES = {
    "light": dict(
        surface="#ffffff", ink="#191919", muted="#666666", grid="#e7e7e7", axis="#c2c2c2",
        causes=["#257de0", "#f47230", "#00b894", "#f2a600"], accent="#6a4ce2", past="#9a9a9a",
        states={"Healthy": "#a9dcb1", "Reduced": "#fbb315", "Off": "#dc3c3d", "No data": "#e7e7e7"},
        ramp=["#e8f1fd", "#0e3d7e"],
    ),
    "dark": dict(
        surface="#191919", ink="#efefef", muted="#9c9c9c", grid="#303030", axis="#474747",
        causes=["#338ced", "#e76624", "#00a888", "#d28e05"], accent="#9887ef", past="#8a8a8a",
        states={"Healthy": "#1f5a2b", "Reduced": "#fbb315", "Off": "#dc3c3d", "No data": "#303030"},
        ramp=["#16263d", "#9dc8f7"],
    ),
}
FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'
MONTH_AXIS = dict(format="%b %Y", labelOverlap=True, tickCount="month", title=None, grid=False)


class Charts:
    def __init__(self, mode: str):
        self.c = THEMES[mode]

    def _finish(self, chart: alt.Chart, height) -> alt.Chart:
        c = self.c
        return (
            chart.properties(height=height, background="transparent")
            .configure(font=FONT)
            .configure_view(stroke=None)
            .configure_axis(
                labelColor=c["muted"], titleColor=c["muted"], gridColor=c["grid"], domainColor=c["axis"],
                tickColor=c["axis"], labelFontSize=12, titleFontSize=12, titleFontWeight="normal", labelLimit=240,
            )
            .configure_legend(
                labelColor=c["muted"], title=None, orient="top", labelFontSize=12, labelLimit=260, symbolType="square",
            )
        )

    def _cause_color(self, **kwargs):
        return alt.Color("cause:N", scale=alt.Scale(domain=list(CAUSES.values()), range=self.c["causes"]), **kwargs)

    def losses(self, data: pd.DataFrame) -> alt.Chart:
        base = alt.Chart(data).encode(
            y=alt.Y("cause:N", sort=list(data.sort_values("mwh", ascending=False).cause), title=None, axis=alt.Axis(domain=False, ticks=False)),
            x=alt.X("mwh:Q", title="MWh lost", axis=alt.Axis(tickCount=5)),
            tooltip=[alt.Tooltip("mwh:Q", title="MWh lost", format=",.1f"),
                     alt.Tooltip("share:Q", title="Share of expected", format=".1%"),
                     alt.Tooltip("cause:N", title="Cause")],
        )
        bars = base.mark_bar(size=20, cornerRadiusEnd=4).encode(color=self._cause_color(legend=None))
        labels = base.mark_text(align="left", dx=6, color=self.c["ink"], fontSize=12).encode(
            text=alt.Text("mwh:Q", format=",.0f"))
        return self._finish(bars + labels, alt.Step(38))

    def monthly_losses(self, data: pd.DataFrame) -> alt.Chart:
        order = {name: i for i, name in enumerate(CAUSES.values())}
        present = [name for name in CAUSES.values() if name in set(data.cause)]
        colors = [self.c["causes"][order[name]] for name in present]
        # Pointing off can gain a little energy; a stack can't show a negative part.
        data = data.assign(order=data.cause.map(order), drawn=data.mwh.clip(lower=0))
        chart = alt.Chart(data).mark_bar(size=20, stroke=self.c["surface"], strokeWidth=2).encode(
            x=alt.X("month:T", axis=alt.Axis(**MONTH_AXIS), scale=alt.Scale(padding=16)),
            y=alt.Y("drawn:Q", title="MWh lost"),
            color=alt.Color("cause:N", scale=alt.Scale(domain=present, range=colors)),
            order="order:Q",
            tooltip=[alt.Tooltip("mwh:Q", title="MWh lost", format=",.1f"),
                     alt.Tooltip("share:Q", title="Share of expected", format=".1%"),
                     alt.Tooltip("cause:N", title="Cause"),
                     alt.Tooltip("month:T", title="Month", format="%B %Y")],
        )
        return self._finish(chart, 280)

    def _reference(self, value: float, **y) -> alt.Chart:
        return alt.Chart(pd.DataFrame({"y": [value]})).mark_rule(
            strokeDash=[6, 4], strokeWidth=1.5, color=self.c["muted"]).encode(y=alt.Y("y:Q", **y))

    def monthly_index(self, data: pd.DataFrame) -> alt.Chart:
        names = ["As built", "Hardware-adjusted"]
        rows = data.melt("month", names, "index", "value")
        base = alt.Chart(rows).encode(
            x=alt.X("month:T", axis=alt.Axis(**MONTH_AXIS)),
            y=alt.Y("value:Q", title="Measured / expected", scale=alt.Scale(zero=False, padding=16),
                    axis=alt.Axis(format=".2f", tickCount=5)),
            color=alt.Color("index:N", scale=alt.Scale(domain=names, range=[self.c["past"], self.c["accent"]])),
        )
        nearest = alt.selection_point(on="pointerover", nearest=True, fields=["month"], empty=False)
        points = base.mark_circle(size=70, opacity=1, stroke=self.c["surface"], strokeWidth=2)
        hover = alt.Chart(data).mark_rule(color=self.c["axis"]).encode(
            x="month:T", opacity=alt.condition(nearest, alt.value(1), alt.value(0)),
            tooltip=[alt.Tooltip(f"{n}:Q", format=".3f") for n in names]
            + [alt.Tooltip("month:T", title="Month", format="%B %Y")],
        ).add_params(nearest)
        return self._finish(hover + self._reference(1.0)
                            + base.mark_line(strokeWidth=2) + points, 280)

    def unit_grid(self, runs: pd.DataFrame) -> alt.Chart:
        states = [s for s in self.c["states"] if s in set(runs.state)]
        labels = list(dict.fromkeys(runs.label))
        chart = alt.Chart(runs).mark_bar(height=alt.RelativeBandSize(0.8)).encode(
            x=alt.X("start:T", axis=alt.Axis(**{**MONTH_AXIS, "orient": "top"})), x2="end:T",
            y=alt.Y("label:N", sort=labels, title=None, axis=alt.Axis(domain=False, ticks=False)),
            color=alt.Color("state:N", scale=alt.Scale(domain=states, range=[self.c["states"][s] for s in states])),
            tooltip=[alt.Tooltip("status:N", title="Status"), alt.Tooltip("label:N", title="Unit"),
                     alt.Tooltip("start:T", title="From", format="%b %-d, %Y"),
                     alt.Tooltip("last:T", title="To", format="%b %-d, %Y"),
                     alt.Tooltip("days:Q", title="Days"),
                     alt.Tooltip("mwh:Q", title="MWh lost", format=",.1f")],
        )
        return self._finish(chart, alt.Step(18))

    def unit_loss(self, rows: pd.DataFrame) -> alt.Chart:
        chart = alt.Chart(rows).mark_area(
            interpolate="step-after", color=self.c["accent"], opacity=0.25,
            line={"color": self.c["accent"], "strokeWidth": 2},
        ).encode(
            x=alt.X("local_date:T", axis=alt.Axis(**MONTH_AXIS)),
            y=alt.Y("lost_kwh:Q", title="kWh lost per day"),
            tooltip=[alt.Tooltip("lost_kwh:Q", title="kWh lost", format=",.0f"),
                     alt.Tooltip("status:N", title="Status"),
                     alt.Tooltip("local_date:T", title="Date", format="%b %-d, %Y")],
        )
        return self._finish(chart, 200)

    def block_losses(self, data: pd.DataFrame) -> alt.Chart:
        chart = alt.Chart(data).mark_rect(stroke=self.c["surface"], strokeWidth=1).encode(
            x=alt.X("week:T", axis=alt.Axis(**MONTH_AXIS)), x2="week_end:T",
            y=alt.Y("label:N", title=None, axis=alt.Axis(domain=False, ticks=False)),
            color=alt.Color("mwh:Q", scale=alt.Scale(range=self.c["ramp"]),
                            legend=alt.Legend(title="MWh lost per week", titleColor=self.c["muted"],
                                              titleFontWeight="normal", gradientLength=160)),
            tooltip=[alt.Tooltip("mwh:Q", title="MWh lost", format=",.2f"), alt.Tooltip("label:N", title="Block"),
                     alt.Tooltip("week:T", title="Week of", format="%b %-d, %Y")],
        )
        return self._finish(chart, alt.Step(30))

    def panel_index(self, data: pd.DataFrame, events: pd.DataFrame, typical: float) -> alt.Chart:
        low, high = 0.6, 1.3
        drawn = data[data.hardware_adjusted_index.between(low, high)]
        y = dict(scale=alt.Scale(domain=[low, high]), title="Measured / expected",
                 axis=alt.Axis(format=".1f", tickCount=7))
        x = alt.X("local_date:T", axis=alt.Axis(**MONTH_AXIS))
        tooltip = [alt.Tooltip("hardware_adjusted_index:Q", title="Day", format=".3f"),
                   alt.Tooltip("trend:Q", title="Last 30 days", format=".3f"),
                   alt.Tooltip("local_date:T", title="Date", format="%b %-d, %Y")]
        days = alt.Chart(drawn).mark_circle(size=22, opacity=0.45, color=self.c["past"]).encode(
            x=x, y=alt.Y("hardware_adjusted_index:Q", **y))
        trend = alt.Chart(data).mark_line(strokeWidth=2.5, color=self.c["accent"]).encode(
            x=x, y=alt.Y("trend:Q", **y))
        nearest = alt.selection_point(on="pointerover", nearest=True, fields=["local_date"], empty=False)
        hover = alt.Chart(data).mark_rule(color=self.c["axis"]).encode(
            x=x, opacity=alt.condition(nearest, alt.value(1), alt.value(0)), tooltip=tooltip,
        ).add_params(nearest)
        layers = [hover, self._reference(typical, **y), days, trend]
        if len(events):
            layers.insert(0, alt.Chart(events).mark_rect(color=self.c["states"]["Reduced"], opacity=0.22).encode(
                x="start_local:T", x2="end_local:T"))
        return self._finish(alt.layer(*layers), 340)

    def year_over_year(self, data: pd.DataFrame) -> alt.Chart:
        years = sorted(data.year.unique())
        colors = [self.c["past"]] * (len(years) - 1) + [self.c["accent"]]
        names = list(dict.fromkeys(data.sort_values("number").name))
        chart = alt.Chart(data).encode(
            x=alt.X("name:N", sort=names, title=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("Hardware-adjusted:Q", title="Measured / expected",
                    scale=alt.Scale(zero=False, padding=24), axis=alt.Axis(format=".2f", tickCount=5)),
            color=alt.Color("year:N", scale=alt.Scale(domain=years, range=colors)),
            tooltip=[alt.Tooltip("Hardware-adjusted:Q", format=".3f"), alt.Tooltip("name:N", title="Month"),
                     alt.Tooltip("year:N", title="Year")],
        )
        dots = chart.mark_circle(size=110, opacity=1, stroke=self.c["surface"], strokeWidth=2)
        return self._finish(chart.mark_line(strokeWidth=2) + dots, 260)

    def daylight_use(self, data: pd.DataFrame) -> alt.Chart:
        uses = [u for u in EXCLUSIONS.values() if data.loc[data.use == u, "share"].max() > 0.0005]
        colors = dict(zip(EXCLUSIONS.values(), [self.c["past"], *self.c["causes"]]))
        order = {u: i for i, u in enumerate(EXCLUSIONS.values())}
        data = data[data.use.isin(uses)]
        chart = alt.Chart(data.assign(order=data.use.map(order))).mark_bar(
            size=20, stroke=self.c["surface"], strokeWidth=2).encode(
            x=alt.X("month:T", axis=alt.Axis(**MONTH_AXIS), scale=alt.Scale(padding=16)),
            y=alt.Y("share:Q", title="Share of daylight", axis=alt.Axis(format="%"), scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("use:N", scale=alt.Scale(domain=uses, range=[colors[u] for u in uses])),
            order="order:Q",
            tooltip=[alt.Tooltip("share:Q", title="Share", format=".1%"), alt.Tooltip("use:N", title="Intervals"),
                     alt.Tooltip("month:T", title="Month", format="%B %Y")],
        )
        return self._finish(chart, 280)

    def reconciliation(self, data: pd.DataFrame) -> alt.Chart:
        chart = alt.Chart(data).mark_circle(size=36, color=self.c["accent"], opacity=0.6).encode(
            x=alt.X("local_date:T", axis=alt.Axis(**MONTH_AXIS)),
            y=alt.Y("inverter_to_meter_ratio:Q", title="Inverters / meter", scale=alt.Scale(zero=False),
                    axis=alt.Axis(format=".2f", tickCount=5)),
            tooltip=[alt.Tooltip("inverter_to_meter_ratio:Q", title="Ratio", format=".3f"),
                     alt.Tooltip("local_date:T", title="Date", format="%b %-d, %Y")],
        )
        return self._finish(chart, 240)
