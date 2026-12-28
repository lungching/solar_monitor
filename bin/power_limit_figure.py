"""Draw docs/images/power_limit.png: two clear April days at 9068, a year apart.

On the second the inverters are held at a ceiling, and their DC voltage is above normal.
Run from the repo root after a pipeline run: uv run --with matplotlib python bin/power_limit_figure.py
"""

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd

DAYS = {"2024-04-12": ("#8a8a8a", "12 April 2024"), "2025-04-10": ("#6d3bd1", "10 April 2025")}

con = duckdb.connect("data/warehouse/solar_monitor.duckdb", read_only=True)
df = con.sql(f"""
    select p.local_date, p.interval_start_local, p.poa_wm2, p.cell_temp_c, p.measured_ac_kw,
           l.dc_voltage
    from marts.fct_performance_15m as p
    left join (
        select system_id, interval_start_utc, avg(dc_voltage) as dc_voltage
        from intermediate.int_inverter_limit_15m where ac_kw > 100 group by all
    ) as l using (system_id, interval_start_utc)
    where p.system_id = 9068 and p.local_date in ({', '.join(f"'{d}'" for d in DAYS)})
    order by p.interval_start_utc
""").df()
df["day"] = pd.to_datetime(df.local_date).dt.strftime("%Y-%m-%d")
df["clock"] = pd.Timestamp("2000-01-01") + (df.interval_start_local - df.interval_start_local.dt.normalize())

midday = df[df.clock.dt.hour.between(11, 14)]
print(df.groupby("day").agg(poa_kwh_m2=("poa_wm2", lambda s: s.sum() / 4000), mwh=("measured_ac_kw", lambda s: s.sum() / 4000),
                            peak_kw=("measured_ac_kw", "max")).round(2))
print(midday.groupby("day")[["poa_wm2", "cell_temp_c", "measured_ac_kw", "dc_voltage"]].mean().round(1))

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11, "axes.spines.top": False, "axes.spines.right": False})
fig, axes = plt.subplots(1, 3, figsize=(13, 3.9), dpi=150, facecolor="white")
panels = [("poa_wm2", "Sunlight on the panels, W/m²", (0, 1150)), ("measured_ac_kw", "Plant output, kW", (0, 4100)),
          ("dc_voltage", "Average DC voltage, V", (800, 1200))]
for ax, (column, title, limits) in zip(axes, panels):
    for day, (color, label) in DAYS.items():
        rows = df[df.day == day]
        ax.plot(rows.clock, rows[column], color=color, linewidth=2.2, label=label)
    ax.set_title(title, loc="left", fontsize=12, fontweight="bold")
    ax.set_ylim(*limits)
    ax.set_xlim(pd.Timestamp("2000-01-01 06:00"), pd.Timestamp("2000-01-01 20:00"))
    ax.xaxis.set_major_locator(mdates.HourLocator(byhour=[6, 9, 12, 15, 18]))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax.grid(axis="y", color="#e6e6e6")
    ax.set_axisbelow(True)
axes[0].legend(frameon=False, loc="lower center")
fig.tight_layout(w_pad=2.5)
fig.savefig("docs/images/power_limit.png")
