"""Infer UTC offset of naive timestamps from the POA irradiance curve.

Usage: python tz_check.py
"""
import numpy as np
import pandas as pd
from pvlib.solarposition import get_solarposition

SYSTEMS = {
    "2107": dict(path="data/solar_prize_winners/2107_irradiance_data_2024.csv", lat=38.996306, lon=-122.134111, col=None),
    "9068": dict(path="data/solar_prize_winners/9068_irradiance_data_20240101_20250430.csv", lat=40.3864, lon=-104.5512,
                 col="pad_1_poa_irradiance_temp_compensated"),
}


def implied_offsets(path, lat, lon, col):
    df = pd.read_csv(path, parse_dates=["measured_on"])
    df = df[df["measured_on"] < "2025-01-01"]
    poa = df[[c for c in df.columns if col in c][0]] if col else df.iloc[:, 1]
    poa = poa.clip(lower=0)

    hour = df["measured_on"].dt.hour + df["measured_on"].dt.minute / 60
    day = df["measured_on"].dt.normalize()
    work = pd.DataFrame({"day": day, "h": hour, "w": poa})
    work["hw"] = work["h"] * work["w"]
    g = work.groupby("day").agg(hw=("hw", "sum"), w=("w", "sum"))
    g = g[g["w"] > g["w"].median()]            # keep the brighter half of days
    centroid = g["hw"] / g["w"]

    grid = pd.date_range("2024-01-01", "2025-01-01", freq="5min", tz="UTC")
    elev = get_solarposition(grid, lat, lon)["apparent_elevation"]
    transit = elev.groupby(elev.index.normalize()).idxmax()   # UTC time of daily peak
    transit_h = pd.Series(
        (transit.dt.hour + transit.dt.minute / 60).values,
        index=transit.index.tz_localize(None),
    )

    diff = centroid - transit_h.reindex(centroid.index)
    return ((diff + 12) % 24 - 12).dropna()    # wrap into -12..12 hours


for name, s in SYSTEMS.items():
    off = implied_offsets(**{k: v for k, v in s.items()})
    by_month = off.groupby(off.index.month).median().round(1)
    print(f"\n{name}: median implied UTC offset (hours) by month")
    print(by_month.to_string())