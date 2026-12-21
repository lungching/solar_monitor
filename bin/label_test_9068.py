#!/usr/bin/env python3
"""Which interval label convention do 9068's 5-minute files use?

Two independent checks against pvlib's solar noon (transit), per day:

1. Tracker noon crossing: trackers lie flat (0 degrees) at solar noon. Interpolate when
   the plant's median angle crosses zero. Depends on the tracker controller's clock.
2. Power centroid: on clear days a single-axis plant's output is symmetric about solar
   noon (row shading is symmetric too). The energy-weighted mean time of inverter power
   is solar noon, if the trackers point where they should.
3. Daylight midpoint: halfway between the first and last 5-minute POA reading above
   5 W/m2. Sunrise and sunset sit symmetric about solar noon, and at the horizon the
   tracker's angle barely matters, so this checks the logger's clock on its own.

The offset (event time by stamp - solar noon) tells the convention, for 5-minute data:
  start-labeled average  (a value stamped T covers T..T+5)  -> about -2.5 minutes
  instantaneous sample at T                                  -> about  0
  end-labeled average    (covers T-5..T)                     -> about +2.5 minutes

Reads the landed Parquet. From the repo root:
  uv run python bin/label_test_9068.py
"""

import numpy as np
import pandas as pd
import pvlib

TZ = "America/Denver"
LOC = pvlib.location.Location(40.3864, -104.5512, TZ, 1407)


def load(name):
    df = pd.read_parquet(f"data/raw/9068_{name}.parquet")
    t = df.pop("measured_on").dt.tz_localize(TZ, ambiguous="NaT", nonexistent="NaT")
    df.index = t
    return df[df.index.notna() & ~df.index.duplicated()]


trk = load("tracker").astype("float32").replace(0.0, np.nan)  # exactly 0.0 is a sentinel
angle = trk.median(axis=1).dropna()
ac = load("ac_power")
power = ac[[c for c in ac.columns if c.startswith(("inverter_1_ac_power", "inverter_2_ac_power"))]].sum(axis=1, min_count=2)
poa = load("irradiance").filter(like="_149726").iloc[:, 0]

days = sorted(set(angle.index.date))
transit = LOC.get_sun_rise_set_transit(pd.DatetimeIndex([pd.Timestamp(d, tz=TZ) for d in days]), method="spa")["transit"]
transit.index = days

rows = []
for day in days:
    noon = transit[day]
    a = angle[str(day)]
    near = a[(a.index > noon - pd.Timedelta(hours=1.5)) & (a.index < noon + pd.Timedelta(hours=1.5))]
    crossing = np.nan
    if len(near) >= 30:
        sign = np.sign(near.to_numpy())
        idx = np.where((sign[:-1] < 0) & (sign[1:] > 0))[0]
        if len(idx) == 1:
            i = idx[0]
            t0, t1 = near.index[i], near.index[i + 1]
            a0, a1 = near.iloc[i], near.iloc[i + 1]
            if (t1 - t0) == pd.Timedelta(minutes=5):
                crossing = ((t0 + (t1 - t0) * (-a0 / (a1 - a0))) - noon).total_seconds() / 60

    # Clear day: POA smooth and high around noon; centroid over a window symmetric about
    # solar noon, inverters unclipped and complete.
    p = power[str(day)]
    q = poa[str(day)]
    window = (p.index > noon - pd.Timedelta(hours=5)) & (p.index < noon + pd.Timedelta(hours=5))
    pw, qw = p[window], q.reindex(p.index)[window]
    centroid = np.nan
    if len(pw) >= 110 and pw.notna().mean() > 0.98 and pw.max() < 3700 and qw.notna().mean() > 0.98:
        smooth = (qw.diff().abs() < 40).mean() > 0.95 and qw.max() > 600
        if smooth:
            minutes = np.array([(t - noon).total_seconds() / 60 for t in pw.index])
            pv = pw.fillna(0).to_numpy()
            centroid = float((minutes * pv).sum() / pv.sum())
    lit = q[q > 5]
    midpoint = np.nan
    if len(lit) > 50 and q.notna().mean() > 0.98:
        # A label convention shifts the first and last lit readings alike, so the
        # midpoint by stamp moves by the same -2.5 / 0 / +2.5 minutes as the others.
        midpoint = ((lit.index[0] + (lit.index[-1] - lit.index[0]) / 2) - noon).total_seconds() / 60
    rows.append({"date": day, "crossing_min": crossing, "centroid_min": centroid, "daylight_mid_min": midpoint})

r = pd.DataFrame(rows).set_index("date")
r.index = pd.to_datetime(r.index)
print(f"Days with a clean tracker zero crossing: {r.crossing_min.notna().sum()}; clear days for the power centroid: {r.centroid_min.notna().sum()}")
print("\nOffset from solar noon, minutes (event time by stamp minus true solar noon), by month:")
print(r.groupby(r.index.strftime("%Y-%m")).agg(
    crossing_median=("crossing_min", "median"), crossing_days=("crossing_min", "count"),
    centroid_median=("centroid_min", "median"), centroid_days=("centroid_min", "count"),
    daylight_mid_median=("daylight_mid_min", "median"), daylight_days=("daylight_mid_min", "count"),
).round(2).to_string())
print(f"\nAll days: tracker crossing median {r.crossing_min.median():+.2f} min (IQR {r.crossing_min.quantile(.25):+.2f} to {r.crossing_min.quantile(.75):+.2f}); "
      f"power centroid median {r.centroid_min.median():+.2f} min (IQR {r.centroid_min.quantile(.25):+.2f} to {r.centroid_min.quantile(.75):+.2f})")
print(f"Daylight midpoint median {r.daylight_mid_min.median():+.2f} min (IQR {r.daylight_mid_min.quantile(.25):+.2f} to {r.daylight_mid_min.quantile(.75):+.2f})")
print("Expected: start-labeled -2.5, instantaneous 0, end-labeled +2.5")
