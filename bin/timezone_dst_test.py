#!/usr/bin/env python3
"""Hour-level timezone test using the brightest days per month, plus a direct DST check."""
import pandas as pd
from pvlib.solarposition import get_solarposition

SYSTEMS = {
    "2107": {
        "path": "data/solar_prize_winners/2107_irradiance_data_2024.csv",
        "lat": 38.996306,
        "lon": -122.134111,
        "metric_id": "149574",  # poa_irradiance
    },
    "9068": {
        "path": "data/solar_prize_winners/9068_irradiance_data_20240101_20250430.csv",
        "lat": 40.3864,
        "lon": -104.5512,
        "metric_id": "149724",  # pad 1 POA, temperature compensated
    },
}


def poa_column(df, metric_id):
    """Pick the column whose name ends in the metric ID; fail unless exactly one matches."""
    matches = [c for c in df.columns if c.endswith(f"_{metric_id}")]
    if len(matches) != 1:
        raise ValueError(f"expected one column for metric {metric_id}, found {matches}")
    return df[matches[0]]


def monthly_offsets(path, lat, lon, metric_id, top_n=8):
    df = pd.read_csv(path, parse_dates=["measured_on"])
    df = df[df["measured_on"] < "2025-01-01"]
    poa = poa_column(df, metric_id).clip(lower=0)

    work = pd.DataFrame({
        "day": df["measured_on"].dt.normalize(),
        "h": df["measured_on"].dt.hour + df["measured_on"].dt.minute / 60,
        "w": poa,
    })
    work["hw"] = work["h"] * work["w"]
    g = work.groupby("day").agg(hw=("hw", "sum"), w=("w", "sum"))

    grid = pd.date_range("2024-01-01", "2025-01-01", freq="5min", tz="UTC")
    elev = get_solarposition(grid, lat, lon)["apparent_elevation"]
    transit = elev.groupby(elev.index.normalize()).idxmax()
    transit_h = pd.Series((transit.dt.hour + transit.dt.minute / 60).values,
                          index=transit.index.tz_localize(None))

    # brightest days in each month, not brightest days in the year
    best = (g.assign(month=g.index.month)
              .sort_values("w", ascending=False)
              .groupby("month").head(top_n))
    diff = best["hw"] / best["w"] - transit_h.reindex(best.index)
    best = best.assign(offset=(diff + 12) % 24 - 12)
    return best.groupby("month")["offset"].agg(["median", "std", "count"]).round(2)


def dst_check(path):
    t = pd.read_csv(path, usecols=["measured_on"], parse_dates=["measured_on"])["measured_on"]
    for a, b in [("2024-03-10 01:30", "2024-03-10 03:30"), ("2024-11-03 00:30", "2024-11-03 02:30")]:
        w = t[(t >= a) & (t <= b)]
        print(f"  {a} -> {b}: {len(w)} rows")
        print("   ", w.dt.strftime("%H:%M").tolist())


for name, s in SYSTEMS.items():
    print(f"\n{name}: implied UTC offset by month (hours)")
    print(monthly_offsets(**s).to_string())
    print(f"{name}: timestamps around clock changes")
    dst_check(s["path"])
