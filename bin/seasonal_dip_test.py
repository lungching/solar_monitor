#!/usr/bin/env python3
"""Why does 2107's performance index fall from 1.07 in May to 0.91 in September?

Answer (2026-12-17): inverter hardware. Whole inverters were off, and many inverters lost
one or more of their six strings, which the pipeline counted as normal output. With those
losses removed, September matches March, its twin on the sun path.

Reads the pipeline's warehouse (run the pipeline first) and the landed Parquet. Checks:

1. Sun-path pairs: months with the same sun path (Mar/Sep, Apr/Aug, May/Jul, Feb/Oct) see
   the same geometry, so a geometry error in the model would affect both alike.
2. Inverter health: each inverter's daily output per unit of POA, relative to the same
   day's 80th percentile across inverters (heat, haze and dust cancel), and to its own
   healthy level. Levels cluster at sixths: losing one of six strings costs 1/6.
3. The monthly index with hardware losses removed.
4. Temperature: measured/modeled by cell temperature within each month.
5. Rain (optional): daily precipitation from the Open-Meteo archive, if fetched to
   data/external/2107_rain.json (see fetch_rain), to look for soiling washing off.

Run from the repo root: uv run python bin/seasonal_dip_test.py [--fetch-rain]
"""

import json
import sys
import urllib.request
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

WAREHOUSE = "data/warehouse/solar_monitor.duckdb"
RAW = "data/raw/"
RAIN = Path("data/external/2107_rain.json")
STRINGS = 6  # inferred from the data: levels cluster at sixths


def fetch_rain():
    """Daily precipitation for the site from the Open-Meteo historical archive (public)."""
    url = ("https://archive-api.open-meteo.com/v1/archive?latitude=38.9963&longitude=-122.1341"
           "&start_date=2024-01-01&end_date=2024-11-30&daily=precipitation_sum"
           "&timezone=America%2FLos_Angeles")
    req = urllib.request.Request(url, headers={"User-Agent": "solar-analysis-script"})
    RAIN.parent.mkdir(parents=True, exist_ok=True)
    RAIN.write_bytes(urllib.request.urlopen(req, timeout=30).read())


def inverter_levels():
    """Daily level of each inverter: 1 = healthy, k/6 = k of 6 strings producing, 0 = off."""
    e = pd.read_parquet(RAW + "2107_electrical.parquet").set_index("measured_on")
    ac = e[[c for c in e.columns if "_ac_power_" in c]]
    ac.columns = [c.split("_ac_power")[0] for c in ac.columns]
    poa = pd.read_parquet(RAW + "2107_irradiance.parquet").set_index("measured_on")["poa_irradiance_o_149574"]
    j = ac.join(poa.rename("poa"), how="inner").dropna()
    bright = j[(j["poa"] > 600) & (j.drop(columns="poa").max(axis=1) < 29.5)]  # below clipping
    day = bright.index.date
    ratio = bright.drop(columns="poa").groupby(day).sum().div(bright["poa"].groupby(day).sum(), axis=0)
    rel = ratio.div(ratio.quantile(0.8, axis=1), axis=0)
    level = rel / rel.quantile(0.9)
    level.index = pd.to_datetime(level.index)
    return level


def main():
    if "--fetch-rain" in sys.argv:
        fetch_rain()
    con = duckdb.connect(WAREHOUSE, read_only=True)
    monthly = con.sql(
        "select month(month) as m, performance_index as pi from marts.fct_performance_monthly"
    ).df().set_index("m")["pi"]

    level = inverter_levels()
    sixths = (level * STRINGS).round().clip(0, STRINGS)
    off = (sixths == 0).astype(float)
    missing = ((STRINGS - sixths) / STRINGS).where(sixths > 0, 0)
    month = level.index.month
    loss = pd.DataFrame({
        "inverters_off": off.mean(axis=1).groupby(month).mean(),
        "strings_missing": missing.mean(axis=1).groupby(month).mean(),
    })
    loss["available"] = 1 - loss.sum(axis=1)
    loss["index"] = monthly
    loss["index_hardware_removed"] = loss["index"] / loss["available"]

    print("1. Sun-path pairs: index as built -> with hardware losses removed")
    for a, b, name in [(3, 9, "Mar / Sep"), (4, 8, "Apr / Aug"), (5, 7, "May / Jul"), (2, 10, "Feb / Oct")]:
        x, y = loss.loc[a], loss.loc[b]
        print(f"   {name}: {x['index']:.3f} / {y['index']:.3f} ({y['index'] - x['index']:+.3f})"
              f"   ->   {x['index_hardware_removed']:.3f} / {y['index_hardware_removed']:.3f}"
              f" ({y['index_hardware_removed'] - x['index_hardware_removed']:+.3f})")

    v = level.stack()
    v = v[(v > 0.05) & (v < 1.1)]
    hist = pd.cut(v, np.arange(0.05, 1.11, 1 / 48)).value_counts().sort_index()
    print("\n2. Unrounded daily inverter levels (peaks at k/6 = strings producing)")
    for b, n in hist.items():
        k = round(b.mid * STRINGS)
        mark = f"  <- {k}/6" if abs(b.mid * STRINGS - k) < 0.07 else ""
        print(f"   {b.mid:5.3f} {'#' * int(np.ceil(n / 80)):<51}{n:5d}{mark}")
    days = pd.DataFrame({"off": (sixths == 0).sum(), "strings_down": ((sixths > 0) & (sixths < STRINGS)).sum()})
    print("   Inverter-days off or with strings down, worst inverters:")
    print(days[days.sum(axis=1) > 0].sort_values(["off", "strings_down"], ascending=False).head(10).to_string())

    print("\n3. Monthly breakdown (shares of plant capacity)")
    print(loss.round(3).to_string())

    q = con.sql(
        """
        select month(interval_start_local) as m, cell_temp_c, measured_ac_kw / modeled_ac_kw as ratio
        from marts.fct_performance_15m
        where is_usable and poa_wm2 > 600 and modeled_ac_kw > 50
          and not is_modeled_clipping and measured_ac_kw < 700
        """
    ).df()
    slopes = {m: np.polyfit(g["cell_temp_c"], g["ratio"], 1)[0] * 10 for m, g in q.groupby("m") if len(g) > 50}
    print("\n4. Measured/modeled slope per 10 degC of cell temperature, within each month: "
          + ", ".join(f"{m}:{s:+.3f}" for m, s in slopes.items()))

    if RAIN.exists():
        r = json.loads(RAIN.read_text())["daily"]
        rain = pd.Series(r["precipitation_sum"], index=pd.to_datetime(r["time"])).fillna(0)
        avail_day = 1 - off.mean(axis=1) - missing.mean(axis=1)
        d = con.sql("select local_date, performance_index pi, usable_fraction uf, modeled_kwh "
                    "from marts.fct_performance_daily").df()
        d["local_date"] = pd.to_datetime(d["local_date"])
        d = d.set_index("local_date")
        d["adj"] = d["pi"] / avail_day.reindex(d.index)
        good = d[(d["uf"] >= 0.75) & (d["modeled_kwh"] > 1500)].dropna()
        dry = good.loc["2024-05-15":"2024-10-11", "adj"]
        slope = np.polyfit((dry.index - dry.index[0]).days.values, dry.values, 1)[0]
        print(f"\n5. Hardware-adjusted index, dry season May 15 - Oct 11: {slope * 100:+.3f} %/day "
              f"over {len(dry)} days")
        for t, mm in rain[(rain >= 5) & (rain.index >= "2024-04-01") & (rain.index <= "2024-10-31")].items():
            before = good["adj"][: t - pd.Timedelta(days=1)].tail(7).median()
            after = good["adj"][t + pd.Timedelta(days=1):].head(7).median()
            print(f"   rain {t:%Y-%m-%d} ({mm:.0f} mm): 7 covered days before {before:.3f}, after {after:.3f} "
                  f"({after - before:+.3f})")
    else:
        print("\n5. Rain: not fetched (run with --fetch-rain)")


if __name__ == "__main__":
    main()
