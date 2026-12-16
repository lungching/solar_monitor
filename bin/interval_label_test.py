#!/usr/bin/env python3
"""Interval-label test: find the time shift that best aligns measured POA with clear-sky POA.

For each 5-minute label t, the modeled value is the mean of a 1-minute clear-sky POA
model over (t + s - 5 min, t + s]. The best-fit shift s on clear days says what t means:
  s = 0     -> t is the interval end
  s = +2.5  -> t is an instantaneous sample (or interval midpoint)
  s = +5    -> t is the interval start
For 2107 (fixed tilt) the panel azimuth is fitted jointly, because an azimuth error also
shifts the POA curve in time. For 9068 the measured tracker angles set the orientation.
"""
import numpy as np
import pandas as pd
from pvlib import irradiance, tracking
from pvlib.location import Location

DATA = "data/solar_prize_winners/"
SHIFTS = np.arange(-20, 21)  # minutes
MIN_ELEV = 10  # degrees; skip low-sun periods where models are least reliable


def load_poa(path, metric_id, tz):
    df = pd.read_csv(path, parse_dates=["measured_on"])
    col = [c for c in df.columns if c.endswith(f"_{metric_id}")]
    assert len(col) == 1, col
    s = df.set_index("measured_on")[col[0]].clip(lower=0)
    s = s[s.index < "2025-01-01"]
    s.index = s.index.tz_localize(tz, ambiguous="NaT", nonexistent="NaT")
    return s[s.index.notna()].tz_convert("UTC")


def clearsky_1min(loc, start, end):
    times = pd.date_range(start, end, freq="1min", tz="UTC")
    sp = loc.get_solarposition(times)
    try:
        cs = loc.get_clearsky(times, model="ineichen", solar_position=sp)
    except Exception:  # Linke turbidity lookup may need optional deps
        cs = loc.get_clearsky(times, model="ineichen", solar_position=sp, linke_turbidity=3.0)
    return sp, cs


def poa_model(sp, cs, tilt, azimuth):
    poa = irradiance.get_total_irradiance(
        tilt, azimuth, sp["apparent_zenith"], sp["azimuth"],
        cs["dni"], cs["ghi"], cs["dhi"], model="isotropic")["poa_global"]
    return poa.fillna(0).clip(lower=0)


def interval_end_means(poa_1min):
    """Value at minute x = mean of the model over (x - 5 min, x]."""
    return poa_1min.rolling(5, min_periods=5).mean()


def best_shift_per_day(meas, model_end, elev, clear_days):
    """For each clear day, fit meas ~ k * model(t + s); return the s with the lowest RMSE."""
    rows = []
    for day in clear_days:
        m = meas[meas.index.normalize() == day]
        m = m[elev.reindex(m.index) > MIN_ELEV]
        if len(m) < 24:
            continue
        best = None
        for s in SHIFTS:
            p = model_end.reindex(m.index + pd.Timedelta(minutes=int(s))).to_numpy()
            ok = ~np.isnan(p)
            k = (m.to_numpy()[ok] @ p[ok]) / (p[ok] @ p[ok])
            rmse = np.sqrt(np.mean((m.to_numpy()[ok] - k * p[ok]) ** 2))
            if best is None or rmse < best[1]:
                best = (s, rmse, k)
        rows.append({"day": day, "shift": best[0], "rmse": best[1], "k": best[2]})
    return pd.DataFrame(rows)


def pick_clear_days(meas, model_end, elev, n_per_month=6):
    """Days whose measured POA tracks a scaled clear-sky curve most closely, per month."""
    m = meas[elev.reindex(meas.index) > MIN_ELEV]
    p = model_end.reindex(m.index)
    df = pd.DataFrame({"m": m, "p": p}).dropna()
    df["day"] = df.index.normalize()
    stats = []
    for day, g in df.groupby("day"):
        if len(g) < 48 or g["p"].max() < 300:
            continue
        k = (g["m"] @ g["p"]) / (g["p"] @ g["p"])
        nrmse = np.sqrt(np.mean((g["m"] - k * g["p"]) ** 2)) / g["m"].mean()
        stats.append((day, nrmse, k))
    st = pd.DataFrame(stats, columns=["day", "nrmse", "k"])
    st = st[(st["k"] > 0.8) & (st["k"] < 1.25)]
    st["month"] = st["day"].dt.month
    return st.sort_values("nrmse").groupby("month").head(n_per_month)


def report(name, res):
    res = res.assign(month=res["day"].dt.month)
    print(f"\n{name}: best shift by month (minutes; 0 = interval end, +5 = interval start)")
    print(res.groupby("month")["shift"].agg(["median", "min", "max", "count"]).to_string())
    print(f"{name}: overall median shift {res['shift'].median():+.1f} min "
          f"over {len(res)} clear days; median RMSE {res['rmse'].median():.1f} W/m2")


# ---- 2107: fixed tilt 25, nominal azimuth 180; fit azimuth jointly ----
loc = Location(38.996306, -122.134111, altitude=10)
meas = load_poa(DATA + "2107_irradiance_data_2024.csv", "149574", "America/Los_Angeles")
sp, cs = clearsky_1min(loc, meas.index.min() - pd.Timedelta("1h"), meas.index.max() + pd.Timedelta("1h"))
elev = sp["apparent_elevation"]

nominal_end = interval_end_means(poa_model(sp, cs, 25, 180))
clear = pick_clear_days(meas, nominal_end, elev)
print(f"2107: {len(clear)} clear days selected, median normalized RMSE {clear['nrmse'].median():.3f}")

print("\n2107: joint fit of azimuth and shift on clear days")
fits = []
for az in range(166, 196, 2):
    res = best_shift_per_day(meas, interval_end_means(poa_model(sp, cs, 25, az)), elev, clear["day"])
    fits.append((az, res["rmse"].median(), res["shift"].median()))
    print(f"  azimuth {az}: median RMSE {res['rmse'].median():6.2f} W/m2, median shift {res['shift'].median():+.1f} min")
best_az = min(fits, key=lambda f: f[1])[0]
report(f"2107 (azimuth {best_az})",
       best_shift_per_day(meas, interval_end_means(poa_model(sp, cs, 25, best_az)), elev, clear["day"]))
report("2107 (azimuth 180, nominal)", best_shift_per_day(meas, nominal_end, elev, clear["day"]))

# ---- 9068: single-axis tracker; orientation from measured tracker angles ----
loc = Location(40.3864, -104.5512, altitude=1407)
meas = load_poa(DATA + "9068_irradiance_data_20240101_20250430.csv", "149724", "America/Denver")
TRK = DATA + "9068_tracker_data_20240101_20250430.csv"
angle_cols = [c for c in pd.read_csv(TRK, nrows=0).columns if "tracker_angle" in c]
parts = []
for chunk in pd.read_csv(TRK, usecols=["measured_on", *angle_cols], dtype={c: "float32" for c in angle_cols},
                         parse_dates=["measured_on"], chunksize=20_000):  # the file is ~190 MB; keep memory low
    chunk = chunk.set_index("measured_on")
    parts.append(chunk.where(chunk != 0.0).median(axis=1))  # stuck-at-zero trackers excluded
angle = pd.concat(parts)
angle = angle[angle.index < "2025-01-01"]
angle.index = angle.index.tz_localize("America/Denver", ambiguous="NaT", nonexistent="NaT")
angle = angle[angle.index.notna()].tz_convert("UTC")
angle = angle[~angle.index.duplicated()]

sp, cs = clearsky_1min(loc, meas.index.min() - pd.Timedelta("1h"), meas.index.max() + pd.Timedelta("1h"))
elev = sp["apparent_elevation"]

# Sign check: in the morning the tracker should face east. pvlib's ideal tracker gives the convention.
ideal = tracking.singleaxis(sp["apparent_zenith"], sp["azimuth"], axis_azimuth=180, max_angle=60)
morning = angle.index[(angle.index.hour >= 15) & (angle.index.hour < 17)]  # ~08:00-10:00 MST
sign = np.sign(ideal["tracker_theta"].reindex(morning).median()) * np.sign(angle.reindex(morning).median())
print(f"\n9068: tracker angle sign relative to pvlib convention: {sign:+.0f}")
theta = (sign * angle).reindex(sp.index).interpolate(limit=10)  # slow-moving, so 1-min interpolation is fine
orient = tracking.calc_surface_orientation(theta, axis_tilt=0, axis_azimuth=180)
poa9068 = poa_model(sp, cs, orient["surface_tilt"], orient["surface_azimuth"])
model_end = interval_end_means(poa9068)

clear = pick_clear_days(meas, model_end, elev)
print(f"9068: {len(clear)} clear days selected, median normalized RMSE {clear['nrmse'].median():.3f}")
report("9068", best_shift_per_day(meas, model_end, elev, clear["day"]))
