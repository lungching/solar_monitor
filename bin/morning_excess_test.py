#!/usr/bin/env python3
"""Where does 2107's 7-8 am excess come from: the POA sensor or the array?

After correcting for the sensor facing ~15 degrees west of the array (geometry_test.py),
measured/modeled power is still far above 1 at 7-8 am local. On clear days this compares
each side with its own clear-sky expectation at its fitted orientation (tilt 25):

  sensor ratio = POA / clear-sky POA at azimuth 190.5
  array ratio  = inverter sum / (clear-sky POA at azimuth 175 x temperature factor)

Each day's ratios are scaled so that 10:00-14:00 averages 1. A side losing light at low
morning sun shows a ratio below 1 there. Shading by a fixed object should sit at the same
sun position (azimuth and elevation) in every month, so at a different clock time.

Run from the repo root after the pipeline has landed the raw Parquet:
  uv run python bin/morning_excess_test.py
"""

import numpy as np
import pandas as pd
from pvlib import iam, irradiance, temperature

import geometry_test as G

SENSOR_AZ = 190.5
ARRAY_AZ = 175.0
TILT = 25.0


def main():
    df, weather = G.load()
    sp, cs = G.clearsky_1min(df.index.min(), df.index.max())
    weather_1min = weather.reindex(weather.index.union(sp.index)).interpolate("time", limit=150)
    clear = G.pick_clear_days(df, sp, cs)

    local = df.index.tz_convert(G.TZ)
    day = local.normalize()
    sel = day.isin(clear["day"])
    d = df[sel].copy()
    d["day"] = day[sel]
    d["local_hour"] = local[sel].hour + local[sel].minute / 60
    # Sun position at the middle of each 5-minute interval.
    mid = d.index + pd.Timedelta(minutes=2.5)
    d["elev"] = sp["apparent_elevation"].reindex(mid.floor("1min")).to_numpy()
    d["sun_az"] = sp["azimuth"].reindex(mid.floor("1min")).to_numpy()

    sensor_cs = G.to_5min_start(G.poa_1min(sp, cs, TILT, SENSOR_AZ), d.index)
    array_cs = G.to_5min_start(G.poa_1min(sp, cs, TILT, ARRAY_AZ), d.index)
    w = weather_1min.reindex(d.index)
    t_cell = temperature.sapm_cell(array_cs, w["temp_air"].to_numpy(), w["wind"].to_numpy(),
                                   a=-3.56, b=-0.075, deltaT=3)
    d["sensor_ratio"] = d["poa"] / sensor_cs
    d["array_ratio"] = d["power"] / (array_cs * (1 + G.GAMMA * (t_cell - 25)))

    midday = (d["local_hour"] >= 10) & (d["local_hour"] < 14)
    for col in ["sensor_ratio", "array_ratio"]:
        d[col] = d[col] / d[midday].groupby("day")[col].mean().reindex(d["day"]).to_numpy()

    am = d[(d["local_hour"] < 12) & (d["elev"] > 2) & (d["elev"] < 32) & (d["power"] < G.CLIP_KW)]
    am = am.assign(elev_bin=(am["elev"] // 3 * 3).astype(int), month=am["day"].dt.month)

    for col in ["sensor_ratio", "array_ratio"]:
        print(f"\n{col} by sun elevation (rows, degrees) and month, mornings; 1.00 = midday level")
        print(am.pivot_table(index="elev_bin", columns="month", values=col, aggfunc="median")
              .round(2).to_string())

    # Angle of incidence on each plane. If light lost at low sun is reflection from glass
    # at glancing angles, each ratio should collapse onto one curve of its own AOI,
    # whatever the month; a fixed obstruction would not.
    am = am.assign(
        sensor_aoi=irradiance.aoi(TILT, SENSOR_AZ, 90 - am["elev"], am["sun_az"]),
        array_aoi=irradiance.aoi(TILT, ARRAY_AZ, 90 - am["elev"], am["sun_az"]),
    )
    for side in ["sensor", "array"]:
        binned = am.assign(aoi_bin=(am[f"{side}_aoi"] // 5 * 5).astype(int))
        print(f"\n{side}_ratio by {side} angle of incidence (rows, degrees) and month, mornings")
        table = binned.pivot_table(index="aoi_bin", columns="month", values=f"{side}_ratio", aggfunc="median")
        table["all"] = binned.groupby("aoi_bin")[f"{side}_ratio"].median()
        # Beam-weighted reflection loss a glass surface would show (ASHRAE model, b0 = 0.05)
        table["ashrae_iam"] = iam.ashrae(table.index.to_numpy() + 2.5, b=0.05)
        print(table.round(2).to_string())

    print("\nSun azimuth (degrees) at each elevation bin and month, mornings")
    print(am.pivot_table(index="elev_bin", columns="month", values="sun_az", aggfunc="median")
          .round(0).to_string())
    print("\nLocal clock time at each elevation bin and month, mornings")
    print(am.pivot_table(index="elev_bin", columns="month", values="local_hour", aggfunc="median")
          .round(2).to_string())


if __name__ == "__main__":
    main()
