#!/usr/bin/env python3
"""9068 tracker blocks against inverter output: which tracker readings are real?

Trackers are named block-number (1.1-101 ... 2.2-285). When a whole block points away from
the rest of the plant, the inverter it feeds should lose output relative to the other
inverter, if the reading is real. Two cases (2026-12-17):

1. Block 1.1 ran about 14 degrees ahead of the plant from 2024-03-25 to 2024-06-06.
   Inverter 1 / inverter 2 fell from 1.068 to 1.054: a real mis-pointing (about 3% of the
   direct light on half of inverter 1's trackers), and blocks 1.x feed inverter 1.
2. A block reading exactly 0.0 while the plant sits past 20 degrees: the inverter ratio
   doesn't move, so exactly 0.0 means no reading, not a flat tracker (a sentinel).

Reads the landed Parquet. From the repo root:
  uv run python bin/tracker_blocks_test.py
"""

import pandas as pd
import pvlib

loc = pvlib.location.Location(40.3864, -104.5512, "America/Denver", 1407)


def load(name):
    df = pd.read_parquet(f"data/raw/9068_{name}.parquet")
    t = df.pop("measured_on").dt.tz_localize("America/Denver", ambiguous="NaT", nonexistent="NaT")
    df.index = t
    return df[df.index.notna() & ~df.index.duplicated()]


trk = load("tracker").astype("float32")
trk.columns = [c.split("_tracker_angle")[0].replace("tracker_", "") for c in trk.columns]
ac = load("ac_power")
inv1 = ac[[c for c in ac.columns if c.startswith("inverter_1_ac_power")][0]]
inv2 = ac[[c for c in ac.columns if c.startswith("inverter_2_ac_power")][0]]

blocks = pd.DataFrame({b: trk[[c for c in trk.columns if c.startswith(b)]].median(axis=1)
                       for b in ["1.1", "1.2", "2.1", "2.2"]})
blocks["plant"] = trk.median(axis=1)
j = blocks.join(pd.DataFrame({"inv1": inv1, "inv2": inv2}), how="inner")
j["elev"] = loc.get_solarposition(j.index + pd.Timedelta(minutes=2.5))["apparent_elevation"].values
j = j[(j.elev > 10) & (j.inv1 > 50) & (j.inv2 > 50) & (j.inv1 < 1880) & (j.inv2 < 1880)]
j["ratio"] = j.inv1 / j.inv2
normal = (j[["1.1", "1.2", "2.1", "2.2"]].sub(j["plant"], axis=0).abs() < 3).all(axis=1)


def compare(mask, label):
    x = j[mask]
    base = j[normal & j.index.hour.isin(x.index.hour.unique())]
    print(f"{label}: {len(x):,} rows; inverter 1 / inverter 2 {x.ratio.median():.3f} "
          f"against {base.ratio.median():.3f} when every block tracks")


offset = (j["1.1"] - j["plant"]).abs() > 10
compare(offset & (j.index >= "2024-03-25") & (j.index < "2024-06-07"),
        "Block 1.1 more than 10 degrees off the plant, 2024-03-25 to 06-06")
for b in ["1.2", "2.1", "2.2"]:
    compare((j[b] == 0) & (j["plant"].abs() > 20), f"Block {b} reads exactly 0.0, plant past 20 degrees")
