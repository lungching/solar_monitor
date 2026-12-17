#!/usr/bin/env python3
"""First look at system 9068 (Kersey, CO; single-axis trackers), to settle how to model it.

1. POA pads: do pad 1 and pad 2 agree, and what does temperature compensation change?
2. Which pad to trust: stuck (frozen) values, and which pad's reading tracks inverter
   output more steadily through the day and from day to day. Also whether the sensors
   ride on the trackers: a tracker-mounted sensor reads 700-900 W/m2 at 8 am (flat-topped
   clear-day curves), so where the array falls short of it in the morning and evening,
   rows are shading each other where the sensor can't see.
3. Trackers: the median angle against pvlib's single-axis model (range, backtracking),
   its sign convention, and trackers that sit away from the others (stuck).
4. Inverters: is inverter_N AC power the sum of its four modules?
5. Thermocouples: do the working ones agree?

Run from the repo root under a memory cap:
  systemd-run --user --scope -p MemoryMax=2G -p MemorySwapMax=0 uv run python bin/explore_9068.py
"""

import numpy as np
import pandas as pd
import pvlib

SRC = "data/solar_prize_winners/9068_{}_data_20240101_20250430.csv"
TZ = "America/Denver"
LOC = pvlib.location.Location(40.3864, -104.5512, TZ, 1407)


def read(name, columns=None, chunksize=None):
    head = pd.read_csv(SRC.format(name), nrows=0).columns
    use = ["measured_on"] + [c for c in head if c != "measured_on" and (columns is None or any(k in c for k in columns))]
    kw = dict(usecols=use, dtype={c: "float32" for c in use[1:]})
    if chunksize:
        df = pd.concat(pd.read_csv(SRC.format(name), chunksize=chunksize, **kw))
    else:
        df = pd.read_csv(SRC.format(name), **kw)
    t = pd.to_datetime(df.pop("measured_on")).dt.tz_localize(TZ, ambiguous="NaT", nonexistent="NaT")
    df.index = t
    return df[df.index.notna()]


def short(c):
    return c.rsplit("_", 1)[-1]


def main():
    irr = read("irradiance")
    irr.columns = ["pad1_raw", "pad1_comp", "pad2_raw", "pad2_comp"]

    print("1. POA pads, intervals with both pads above 200 W/m2 (5-minute)")
    day = irr[(irr["pad1_comp"] > 200) & (irr["pad2_comp"] > 200)]
    print(f"   rows: {len(day):,}")
    r = pd.DataFrame({
        "pad2/pad1 comp": day["pad2_comp"] / day["pad1_comp"],
        "pad1 comp/raw": day["pad1_comp"] / day["pad1_raw"],
        "pad2 comp/raw": day["pad2_comp"] / day["pad2_raw"],
    })
    print(r.groupby(r.index.strftime("%Y-%m")).median().round(4).to_string())
    print("   share within 2%:", ((r["pad2/pad1 comp"] - 1).abs() < 0.02).mean().round(3),
          " within 5%:", ((r["pad2/pad1 comp"] - 1).abs() < 0.05).mean().round(3))
    print("   nulls per column:", irr.isna().sum().to_dict())

    trk = read("tracker", chunksize=20000)
    trk.columns = [c.split("_tracker_angle")[0].replace("tracker_", "") for c in trk.columns]
    median_angle = trk.median(axis=1)

    print("\n3. Trackers")
    sp = LOC.get_solarposition(trk.index)
    model = pvlib.tracking.singleaxis(sp["apparent_zenith"], sp["azimuth"], axis_tilt=0,
                                      axis_azimuth=180, max_angle=60, backtrack=True, gcr=0.35)
    up = sp["apparent_elevation"] > 5
    m = pd.DataFrame({"measured": median_angle, "pvlib_60_bt035": model["tracker_theta"],
                      "elev": sp["apparent_elevation"], "hour": trk.index.hour})[up]
    print("   median angle by local hour (all days), against pvlib (max 60, backtracking, gcr 0.35):")
    print(m.groupby("hour")[["measured", "pvlib_60_bt035"]].median().round(1).T.to_string())
    print(f"   measured range: {median_angle.min():.1f} to {median_angle.max():.1f}; "
          f"1st-99th percentile in daylight: {m['measured'].quantile(.01):.1f} to {m['measured'].quantile(.99):.1f}")
    dev = trk[up].sub(median_angle[up], axis=0).abs()
    off = (dev > 10).mean().sort_values(ascending=False)
    print(f"   trackers more than 10 deg from the median in over 5% of daylight rows: {(off > 0.05).sum()} of {len(off)}")
    print("   worst:", off.head(8).round(3).to_dict())
    print("   nulls: median share per tracker", trk.isna().mean().median().round(4),
          "; exact 0.0 share (all hours):", (trk == 0).mean().median().round(4))

    print("\n2. Which pad, and are the pads on the trackers?")
    ac2 = read("ac_power", ["inverter_1_ac_power", "inverter_2_ac_power"])
    ac2.columns = ["i1", "i2"]
    j = irr[~irr.index.duplicated()].join(ac2[~ac2.index.duplicated()], how="inner")
    j["inv"] = j["i1"] + j["i2"]
    j["elev"] = LOC.get_solarposition(j.index + pd.Timedelta(minutes=2.5))["apparent_elevation"].values
    for c in ["pad1_comp", "pad2_comp"]:
        x = j[c]
        length = x.groupby((x != x.shift()).cumsum()).transform("size")
        flat = (length >= 12) & (x > 50) & (j["elev"] > 5)
        print(f"   {c}: same value for an hour or more in daylight: {flat.sum():,} rows on "
              f"{len(set(j.index[flat].date))} days")
    ok = (j["inv"] < 3600) & (j["pad1_comp"] > 300) & (j["pad2_comp"] > 300) & (j["i1"] > 50) & (j["i2"] > 50)
    for c in ["pad1_comp", "pad2_comp"]:
        x = j[c]
        ok &= x.groupby((x != x.shift()).cumsum()).transform("size") < 6
    k = j[ok].copy()
    k["season"] = np.where(k.index.month.isin([11, 12, 1, 2]), "winter",
                           np.where(k.index.month.isin([5, 6, 7, 8]), "summer", "spring/fall"))
    for c in ["pad1_comp", "pad2_comp"]:
        t = (k["inv"] / k[c]).groupby([k["season"], k.index.hour]).median().unstack()
        t = t.div(t.median(axis=1), axis=0)
        print(f"   inverter kW per W/m2 on {c} by local hour, relative to the season's median "
              "(a tracker-mounted sensor reads high at low sun, so the array falls short where rows shade it):")
        print(t.round(2).to_string())
        d = k.groupby(k.index.date)[["inv", c]].sum()
        r = d["inv"] / d[c]
        print(f"   day-to-day variation of inverter energy / POA: {r.std() / r.mean():.3f}")

    print("\n4. Inverters: inverter_N against the sum of its modules (rows above 100 kW)")
    ac = read("ac_power", ["ac_power"])
    ac.columns = [c.split("_ac_power")[0] for c in ac.columns]
    for n in (1, 2):
        mods = ac[[c for c in ac.columns if c.startswith(f"inverter_module_{n}.")]].sum(axis=1, min_count=4)
        ok = ac[f"inverter_{n}"] > 100
        ratio = (ac[f"inverter_{n}"] / mods)[ok]
        print(f"   inverter_{n}: median ratio {ratio.median():.4f}, 1st-99th {ratio.quantile(.01):.4f}-{ratio.quantile(.99):.4f}, "
              f"max {ac[f'inverter_{n}'].max():.0f} kW, 99.9th pct {ac[f'inverter_{n}'].quantile(.999):.0f}")
    print("   nulls:", ac.isna().sum().to_dict())

    print("\n5. Thermocouples (back of module) and ambient, rows with POA > 600")
    env = read("environment", ["thermocouple", "ambient_temperature_(c)_o"])
    env.columns = ["ambient", "p1_t1", "p1_t2", "p2_t1", "p2_t2"]
    j = env.join(poa.rename("poa"), how="inner")
    bright = j[j["poa"] > 600]
    print(bright[["p1_t1", "p1_t2", "p2_t1", "p2_t2", "ambient"]].describe().round(1).to_string())
    good = bright[["p1_t1", "p1_t2", "p2_t2"]]
    print("   spread across the three working thermocouples (max - min), median and 95th pct:",
          (good.max(axis=1) - good.min(axis=1)).median().round(2),
          (good.max(axis=1) - good.min(axis=1)).quantile(.95).round(2))
    print("   pad 2 sensor 2 minus pad 1 median:",
          (bright["p2_t2"] - bright[["p1_t1", "p1_t2"]].median(axis=1)).median().round(2))


if __name__ == "__main__":
    main()
