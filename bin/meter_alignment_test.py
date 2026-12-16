#!/usr/bin/env python3
"""Model-free interval-label test for 2107: 5-minute inverter power vs the 15-minute revenue meter.

Both files report average AC power in kW. The meter value stamped T is compared with the mean of
the three 5-minute readings stamped T+L-10, T+L-5 and T+L, for L from -20 to +20 minutes.
The best L identifies the conventions, assuming the meter and inverters see the same power:
   0   both files label interval ends
  +10  both files label interval starts
   -5  meter labels ends, 5-minute file labels starts
  +15  meter labels starts, 5-minute file labels ends
"""
import numpy as np
import pandas as pd

DATA = "data/solar_prize_winners/"
LAGS = range(-20, 25, 5)

elec = pd.read_csv(DATA + "2107_electrical_data_2024.csv", parse_dates=["measured_on"]).set_index("measured_on")
ac = [c for c in elec.columns if "_ac_power_" in c]
inv = elec[ac].sum(axis=1, min_count=len(ac))  # only timestamps where every inverter reported
inv = inv[~inv.index.duplicated()].asfreq("5min")
meter = pd.read_csv(DATA + "2107_meter_15m_data_2024.csv", parse_dates=["measured_on"]).set_index("measured_on").iloc[:, 0]
meter = meter[~meter.index.duplicated()]
meter = meter[meter.index <= inv.index.max()]
print(f"{len(ac)} inverters; 5-minute rows {inv.notna().sum()}, meter rows {len(meter)}")

roll = inv.rolling(3, min_periods=3).mean()  # value at x = mean of readings stamped x-10, x-5, x


def compare(lag, mask=None):
    p = roll.reindex(meter.index + pd.Timedelta(minutes=lag))
    df = pd.DataFrame({"m": meter.to_numpy(), "p": p.to_numpy()}, index=meter.index).dropna()
    df = df[df["m"] > 5]
    if mask is not None:
        df = df[mask.reindex(df.index, fill_value=False)]
    e = df["m"] - df["p"]
    return pd.Series({"rmse_kw": np.sqrt((e ** 2).mean()), "mean_ratio": (df["p"] / df["m"]).median(),
                      "corr": df["m"].corr(df["p"]), "n": len(df)})


# Cloudy, fast-changing periods carry the most information about timing
step = meter.diff().abs()
variable = (step > 50) | (step.shift(-1) > 50)

for name, mask in (("all daytime periods", None), ("fast-changing periods (meter moves > 50 kW between periods)", variable)):
    res = pd.DataFrame({lag: compare(lag, mask) for lag in LAGS}).T
    res.index.name = "lag_min"
    print(f"\n{name}")
    print(res.round({"rmse_kw": 2, "mean_ratio": 4, "corr": 5}).astype({"n": int}).to_string())
    print(f"best lag: {res['rmse_kw'].idxmin():+d} min")

# Is the answer the same through the year?
print("\nbest lag by month, fast-changing periods")
rows = {}
for mo in range(1, 12):
    mm = variable & (variable.index.month == mo)
    r = pd.DataFrame({lag: compare(lag, mm) for lag in LAGS}).T
    if r["n"].iloc[0] >= 20:
        rows[mo] = {"best_lag": r["rmse_kw"].idxmin(), "rmse_at_0": round(r.loc[0, "rmse_kw"], 1),
                    "rmse_at_10": round(r.loc[10, "rmse_kw"], 1), "n": int(r["n"].iloc[0])}
print(pd.DataFrame(rows).T.to_string())
