#!/usr/bin/env python3
"""Fit 9068's row-to-row shading: ground coverage ratio (GCR) and the shape of the loss.

9068's trackers don't backtrack, so at low sun each row shades the next, where the
tracker-mounted POA sensors can't see it. Uses the pipeline's own decomposed sky
(pvlib.modeled_output), module temperatures and median tracker angle, on intervals with
every inverter fully available, no tracker misalignment and no clipping:

  1. scale an irradiance-and-temperature power proxy to measured power at high sun
     (elevation above 35 degrees, where nothing shades);
  2. for each candidate loss shape and GCR, predict power at low sun (3-30 degrees) and
     score it interval by interval (RMSE), plus the low-sun energy ratio.

Shapes: linear (pvlib's shaded fraction of the direct light is lost, optionally times k)
and stepped (direct light lost in steps of 1/k of the width: k=1 means any shade removes
it all). An earlier version compared hourly medians instead, which hid partly shaded
intervals and wrongly favoured the fully stepped shape.

Run the pipeline first. From the repo root:
  uv run python bin/row_shading_fit.py
"""

import duckdb
import numpy as np
import pandas as pd
import pvlib
from pvlib import iam, irradiance, shading, tracking

con = duckdb.connect("data/warehouse/solar_monitor.duckdb", read_only=True)
d = con.sql(
    """
    select i.interval_start_utc, i.solar_zenith_deg as z, i.solar_azimuth_deg as az,
           i.solar_elevation_deg as el, i.tracker_angle_deg as ang, i.inverter_ac_kw as meas,
           i.module_temp_c as tmod, m.ghi_est_wm2 as ghi, m.dni_est_wm2 as dni,
           m.dhi_est_wm2 as dhi, m.poa_array_wm2 as poa,
           f.available_fraction as avail, f.tracker_misalignment_kw as tmk, f.tracker_control_kw as tck
    from intermediate.int_model_inputs_15m as i
    join pvlib.modeled_output as m using (system_id, interval_start_utc)
    join marts.fct_performance_15m as f using (system_id, interval_start_utc)
    where system_id = 9068 and m.is_modeled and i.solar_elevation_deg > 2
      and i.inverter_ac_kw_complete
    """
).df()
d = d[(d.avail > 0.99) & (d.meas < 3700) & (d.meas > 20) & (d.tmk.abs() < 5) & (d.tck.abs() < 5)].copy()
times = pd.DatetimeIndex(d.interval_start_utc).tz_localize("UTC") + pd.Timedelta(minutes=7.5)
d.index = times

surface = tracking.calc_surface_orientation(d.ang, 0, 180)
parts = irradiance.get_total_irradiance(
    surface.surface_tilt, surface.surface_azimuth, d.z, d.az, d.dni, d.ghi, d.dhi,
    dni_extra=irradiance.get_extra_radiation(times),
    airmass=pvlib.atmosphere.get_relative_airmass(d.z), albedo=0.25, model="perez",
)
aoi = irradiance.aoi(surface.surface_tilt, surface.surface_azimuth, d.z, d.az)
beam = (parts.poa_direct * iam.physical(aoi)).fillna(0)
diffuse = (parts.poa_global - parts.poa_direct).fillna(0) * 0.95
temp_factor = 1 - 0.0028 * (d.tmod + d.poa / 1000 * 3 - 25)
high_sun = d.el > 35
low_sun = (d.el > 3) & (d.el < 30)


def evaluate(gcr, shape, k=1.0):
    sf = shading.shaded_fraction1d(d.z, d.az, 180, d.ang, collector_width=1, pitch=1 / gcr).fillna(0)
    loss = (sf * k).clip(upper=1) if shape == "linear" else np.ceil(sf * k - 1e-9) / k
    proxy = (beam * (1 - loss) + diffuse) * temp_factor
    pred = proxy * d.meas[high_sun].sum() / proxy[high_sun].sum()
    rmse = np.sqrt(((d.meas - pred)[low_sun] ** 2).mean())
    return rmse, d.meas[low_sun].sum() / pred[low_sun].sum(), pred


rows = []
for gcr in np.round(np.arange(0.25, 0.71, 0.05), 2):
    rows += [("linear", gcr, k, *evaluate(gcr, "linear", k)[:2]) for k in (1, 1.5, 2, 3, 4, 6)]
    rows += [("step", gcr, k, *evaluate(gcr, "step", k)[:2]) for k in (1, 2, 3, 4)]
r = pd.DataFrame(rows, columns=["shape", "gcr", "k", "rmse_kw", "low_sun_energy_ratio"]).sort_values("rmse_kw")
rmse0, ratio0, _ = evaluate(0.3, "linear", 0)
print(f"{len(d):,} intervals ({low_sun.sum():,} at low sun). Without shading: RMSE {rmse0:.0f} kW, "
      f"low-sun energy ratio {ratio0:.3f}")
print("\nBest fits:")
print(r.head(8).round(3).to_string(index=False))
print("\nBest per shape:")
print(r.groupby("shape").head(1).round(3).to_string(index=False))
print("\nLinear, fine grid:")
for gcr in np.arange(0.34, 0.415, 0.01):
    rmse, ratio, _ = evaluate(gcr, "linear")
    print(f"  GCR {gcr:.2f}: RMSE {rmse:.1f} kW, low-sun energy ratio {ratio:.3f}")
_, _, pred = evaluate(0.37, "linear")
hour = d.index.tz_convert("America/Denver").hour
print("\nMeasured / predicted by local hour, linear GCR 0.37:")
print((d.meas.groupby(hour).sum() / pred.groupby(hour).sum()).round(3).to_dict())
