#!/usr/bin/env python3
"""Geometry test for 2107: which panel orientation best explains the POA sensor, and
which best explains the array's power?

Measured/modeled power at 2107 runs high in the morning and low in the evening, while
POA and inverter power are time-aligned (lag 0). So the sensor and the array see the sun
differently. This script fits an effective orientation (tilt, azimuth) for each, on clear
days, using clear-sky irradiance transposed to candidate orientations:

  sensor: POA(t)          ~ k_day * clear-sky POA(t; tilt, azimuth)
  array:  inverter sum(t) ~ k_day * clear-sky POA(t; tilt, azimuth) * temperature factor(t)

k_day is a free scale per day, so only the shape of each day's curve matters, not its
level (haze, soiling and losses only move k). Fits run over all clear days and per month:
an orientation difference should give the same answer every season, while shading
should come and go with the sun's path.

Run from the repo root after the pipeline has landed the raw Parquet:
  uv run python bin/geometry_test.py
"""

import numpy as np
import pandas as pd
from pvlib import iam, irradiance, temperature
from pvlib.location import Location

RAW = "data/raw/"
TZ = "America/Los_Angeles"
LOC = Location(38.996306, -122.134111, altitude=10)
NOMINAL = (25.0, 180.0)
GAMMA = -0.004  # assumed, as in system_parameters
MIN_ELEV = 10  # degrees
CLIP_KW = 690  # leave out intervals near the 720 kW clipping limit
CLEAR_DAYS_PER_MONTH = 8


def localize(index):
    idx = index.tz_localize(TZ, ambiguous="NaT", nonexistent="NaT")
    return idx


def load():
    """5-minute POA and inverter sum, hourly weather interpolated to 1-minute, in UTC."""
    e = pd.read_parquet(RAW + "2107_electrical.parquet").set_index("measured_on")
    ac = e[[c for c in e.columns if "_ac_power_" in c]]
    power = ac.sum(axis=1, min_count=ac.shape[1])
    poa = pd.read_parquet(RAW + "2107_irradiance.parquet").set_index("measured_on")[
        "poa_irradiance_o_149574"
    ]
    df = pd.concat({"poa": poa, "power": power}, axis=1)
    df.index = localize(df.index)
    df = df[df.index.notna()].tz_convert("UTC")

    env = pd.read_parquet(RAW + "2107_environment.parquet").set_index("measured_on")
    env = env[env.index.minute == 0]  # hourly samples (decision 18)
    env.index = localize(env.index)
    env = env[env.index.notna()].tz_convert("UTC")
    weather = pd.DataFrame(
        {
            "temp_air": (env["ambient_temperature_o_149575"] - 32) * 5 / 9,
            "wind": env["wind_speed_o_149576"] * 0.44704,
        }
    )
    return df, weather


def clearsky_1min(start, end):
    times = pd.date_range(start.floor("D"), end.ceil("D"), freq="1min", tz="UTC")
    sp = LOC.get_solarposition(times)
    cs = LOC.get_clearsky(times, model="ineichen", solar_position=sp)
    return sp, cs


def poa_1min(sp, cs, tilt, azimuth, reflection=False):
    """Clear-sky POA on a plane. With reflection=True, the light a glass-covered surface
    actually absorbs: beam scaled by pvlib's physical IAM at its angle of incidence,
    diffuse by the matching hemispherical averages."""
    parts = irradiance.get_total_irradiance(
        tilt, azimuth, sp["apparent_zenith"], sp["azimuth"],
        cs["dni"], cs["ghi"], cs["dhi"], model="isotropic",
    )
    if not reflection:
        return parts["poa_global"].fillna(0).clip(lower=0)
    aoi = irradiance.aoi(tilt, azimuth, sp["apparent_zenith"], sp["azimuth"])
    diffuse = iam.marion_diffuse("physical", surface_tilt=tilt)
    poa = (parts["poa_direct"] * iam.physical(aoi)
           + parts["poa_sky_diffuse"] * diffuse["sky"]
           + parts["poa_ground_diffuse"] * diffuse["ground"])
    return poa.fillna(0).clip(lower=0)


def to_5min_start(series_1min, labels):
    """Mean over [t, t+5 min) for each start-labeled 5-minute timestamp t."""
    forward = series_1min[::-1].rolling(5, min_periods=5).mean()[::-1]
    return forward.reindex(labels).to_numpy()


def pick_clear_days(df, sp, cs):
    """Days whose POA and power both follow a smooth, scaled clear-sky curve."""
    elev = sp["apparent_elevation"].reindex(df.index)
    nominal = pd.Series(to_5min_start(poa_1min(sp, cs, *NOMINAL), df.index), index=df.index)
    rows = []
    local_day = df.index.tz_convert(TZ).normalize()
    for day, g in df[elev > MIN_ELEV].groupby(local_day[elev > MIN_ELEV]):
        g = g.dropna()
        p = nominal.reindex(g.index)
        if len(g) < 100 or p.max() < 500:
            continue
        stats = []
        for col in ["poa", "power"]:
            k = (g[col] @ p) / (p @ p)
            stats.append(np.sqrt(np.mean((g[col] - k * p) ** 2)) / g[col].mean())
        # smoothness: big jumps between neighbouring readings mean clouds
        jumps = g["poa"].diff().abs().quantile(0.98) / g["poa"].max()
        rows.append((day, max(stats), jumps))
    st = pd.DataFrame(rows, columns=["day", "nrmse", "jumps"])
    st = st[(st["nrmse"] < 0.25) & (st["jumps"] < 0.06)]
    st["month"] = st["day"].dt.month
    return st.sort_values("nrmse").groupby("month").head(CLEAR_DAYS_PER_MONTH)


def score(target, model, day_of, days):
    """RMS over days of each day's normalized SSE, with a free scale k per day."""
    total = 0.0
    for d in days:
        m = day_of == d
        y, p = target[m], model[m]
        k = (y @ p) / (p @ p)
        total += np.sum((y - k * p) ** 2) / np.sum(y**2)
    return np.sqrt(total / len(days))


def grid_fit(targets, sp, cs, labels, day_of, tilts, azimuths):
    """Score every (tilt, azimuth) against each target; return the best per target."""
    days = np.unique(day_of)
    best = {name: None for name in targets}
    for tilt in tilts:
        for az in azimuths:
            base = to_5min_start(poa_1min(sp, cs, tilt, az), labels)
            for name, (target, factor) in targets.items():
                sc = score(target, base * factor, day_of, days)
                if best[name] is None or sc < best[name][2]:
                    best[name] = (float(tilt), float(az), sc)
    return best


def fit_both(sub, sp, cs, weather_1min, label):
    labels = sub.index
    day_of = sub["day"].to_numpy()
    # Only the minutes of the selected days, so each candidate orientation is cheap.
    minutes = sp.index[sp.index.tz_convert(TZ).normalize().isin(np.unique(day_of))]
    sp, cs = sp.loc[minutes], cs.loc[minutes]

    # Temperature factor for the array: cell temperature from clear-sky POA at nominal
    # orientation, measured ambient and wind. It only changes the curve's shape a little.
    poa_nom = to_5min_start(poa_1min(sp, cs, *NOMINAL), labels)
    w = weather_1min.reindex(labels)
    t_cell = temperature.sapm_cell(poa_nom, w["temp_air"].to_numpy(), w["wind"].to_numpy(),
                                   a=-3.56, b=-0.075, deltaT=3)
    temp_factor = np.asarray(1 + GAMMA * (t_cell - 25), dtype=float)

    ok = ~np.isnan(temp_factor)
    labels, day_of, temp_factor = labels[ok], day_of[ok], temp_factor[ok]
    targets = {
        "sensor": (sub["poa"].to_numpy()[ok], 1.0),
        "array": (sub["power"].to_numpy()[ok], temp_factor),
    }
    coarse = grid_fit(targets, sp, cs, labels, day_of, np.arange(5, 46, 2.5), np.arange(150, 211, 2.5))
    results = {}
    for name in targets:
        t0, a0, _ = coarse[name]
        fine = grid_fit({name: targets[name]}, sp, cs, labels, day_of,
                        np.arange(t0 - 2.5, t0 + 2.6, 0.5), np.arange(a0 - 2.5, a0 + 2.6, 0.5))
        nominal = grid_fit({name: targets[name]}, sp, cs, labels, day_of, [NOMINAL[0]], [NOMINAL[1]])
        results[name] = (*fine[name], nominal[name][2])
    s, a = results["sensor"], results["array"]
    print(f"{label:>8} | sensor tilt {s[0]:4.1f} az {s[1]:5.1f} (err {s[2]:.4f}, nominal {s[3]:.4f})"
          f" | array tilt {a[0]:4.1f} az {a[1]:5.1f} (err {a[2]:.4f}, nominal {a[3]:.4f})", flush=True)
    return results


def main():
    df, weather = load()
    sp, cs = clearsky_1min(df.index.min(), df.index.max())
    weather_1min = weather.reindex(weather.index.union(sp.index)).interpolate("time", limit=150)

    clear = pick_clear_days(df, sp, cs)
    print(f"{len(clear)} clear days selected; per month: "
          + ", ".join(f"{m}:{n}" for m, n in clear.groupby("month").size().items()))

    local_day = df.index.tz_convert(TZ).normalize()
    elev = sp["apparent_elevation"].reindex(df.index)
    keep = local_day.isin(clear["day"]) & (elev > MIN_ELEV).to_numpy() & (df["power"] < CLIP_KW).to_numpy()
    sub = df[keep].dropna().assign(day=local_day[keep][df[keep].notna().all(axis=1)])

    print("\nBest-fit orientation (err = RMS of normalized residuals; nominal = tilt 25, az 180)")
    fit_both(sub, sp, cs, weather_1min, "all")
    for month, g in sub.groupby(sub["day"].dt.month):
        fit_both(g, sp, cs, weather_1min, f"month {month}")


if __name__ == "__main__":
    main()
