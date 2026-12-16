"""Expected output from pvlib: measured POA irradiance, moved to the array's plane, into PVWatts.

2107's POA sensor faces about 14 degrees west of the array (bin/geometry_test.py), and
both lose light to glass reflection at glancing angles (bin/morning_excess_test.py). So
the sensor reading is not the light the array receives. For each 15-minute interval:

  1. Undo the sensor's own reflection loss, to get the irradiance on the sensor's plane.
  2. GTI-DIRINT: split that into the sun's direct (DNI) and diffuse (DHI) components and
     the matching horizontal total (GHI). It inverts the usual transposition: given what a
     tilted plane received, estimate the sky that produced it.
  3. Transpose that sky onto the array's plane (Perez model).
  4. Apply the array's reflection loss: the "effective irradiance" its cells absorb.
  5. Cell temperature (SAPM) from the array-plane irradiance, ambient and wind.
  6. DC power: pvwatts_dc from effective irradiance, scaled by DC losses.
  7. AC power: PVWatts inverter model, clipped at the plant's AC limit.

For comparison, the same DC/AC steps also run on the raw sensor reading
(`modeled_ac_kw_sensor_plane`): the model before this correction.

Reads intermediate.int_model_inputs_15m, intermediate.int_system_parameters and
seeds.systems; writes pvlib.modeled_output, a dbt source for the performance marts. An
interval is modeled only when every input it needs is complete; otherwise its outputs
are null.
"""

import dagster as dg
import duckdb
import numpy as np
import pandas as pd
import pvlib
from pvlib import atmosphere, iam, irradiance

from solar_monitor import config

REQUIRED_PARAMETERS = [
    "dc_capacity_kw",
    "ac_limit_kw",
    "dc_losses_pct",
    "eta_inv_nom",
    "gamma_pdc",
    "sapm_a",
    "sapm_b",
    "sapm_delta_t",
    "surface_tilt",
    "surface_azimuth",
    "sensor_tilt",
    "sensor_azimuth",
    "albedo",
]

# The grid is interval-start labeled; sun angles are already at interval midpoints.
MIDPOINT = pd.Timedelta(minutes=7.5)


def absorbed(parts: pd.DataFrame, aoi: pd.Series, tilt: float) -> pd.Series:
    """Light a glass-covered plane absorbs: beam scaled by pvlib's physical IAM at its
    angle of incidence, sky and ground diffuse by the matching hemispherical averages."""
    diffuse = iam.marion_diffuse("physical", surface_tilt=tilt)
    return (
        parts["poa_direct"] * iam.physical(aoi)
        + parts["poa_sky_diffuse"] * diffuse["sky"]
        + parts["poa_ground_diffuse"] * diffuse["ground"]
    )


def to_array_plane(sensor_poa: pd.Series, zenith: pd.Series, azimuth: pd.Series,
                   p: pd.Series, altitude_m: float) -> pd.DataFrame:
    """Steps 1-4: sensor reading -> sky components -> array-plane and effective irradiance."""
    times = sensor_poa.index
    pressure = atmosphere.alt2pres(altitude_m)
    dni_extra = irradiance.get_extra_radiation(times)
    airmass = atmosphere.get_relative_airmass(zenith)
    aoi_sensor = irradiance.aoi(p.sensor_tilt, p.sensor_azimuth, zenith, azimuth)
    aoi_array = irradiance.aoi(p.surface_tilt, p.surface_azimuth, zenith, azimuth)

    def decompose(poa):
        sky = irradiance.gti_dirint(
            poa, aoi_sensor, zenith, azimuth, times, p.sensor_tilt, p.sensor_azimuth,
            pressure=pressure, albedo=p.albedo,
        )
        return sky.fillna({"ghi": 0, "dni": 0, "dhi": 0}).where(poa.notna())

    def plane(sky, tilt, az):
        return irradiance.get_total_irradiance(
            tilt, az, zenith, azimuth, sky["dni"], sky["ghi"], sky["dhi"],
            dni_extra=dni_extra, airmass=airmass, albedo=p.albedo, model="perez",
        )

    # Step 1: the sensor reports what its glass lets through. Estimate the sky from the
    # raw reading, see how much that sky would lose to reflection on the sensor, scale the
    # reading up by that, and decompose again. Two passes settle it.
    poa_sensor = sensor_poa
    for _ in range(2):
        sensor_parts = plane(decompose(poa_sensor), p.sensor_tilt, p.sensor_azimuth)
        kept = absorbed(sensor_parts, aoi_sensor, p.sensor_tilt) / sensor_parts["poa_global"]
        poa_sensor = sensor_poa / kept.where(kept > 0.2).fillna(1.0)
    sky = decompose(poa_sensor)

    array_parts = plane(sky, p.surface_tilt, p.surface_azimuth)
    # Below the horizon Perez has no airmass and returns NaN: no light, so 0.
    known = sensor_poa.notna()
    clean = lambda s: s.fillna(0).clip(lower=0).where(known)
    return pd.DataFrame(
        {
            "ghi_est_wm2": sky["ghi"],
            "dni_est_wm2": sky["dni"],
            "dhi_est_wm2": sky["dhi"],
            "poa_array_wm2": clean(array_parts["poa_global"]),
            "effective_irradiance_wm2": clean(absorbed(array_parts, aoi_array, p.surface_tilt)),
        }
    )


def pvwatts(effective_irradiance, poa_for_temperature, temp_air, wind, p):
    """Steps 5-7: cell temperature, DC and AC power in watts."""
    cell_temp = pvlib.temperature.sapm_cell(
        poa_global=poa_for_temperature, temp_air=temp_air, wind_speed=wind,
        a=p.sapm_a, b=p.sapm_b, deltaT=p.sapm_delta_t,
    )
    dc_w = pvlib.pvsystem.pvwatts_dc(
        effective_irradiance=effective_irradiance, temp_cell=cell_temp,
        pdc0=p.dc_capacity_kw * 1000, gamma_pdc=p.gamma_pdc,
    ) * (1 - p.dc_losses_pct / 100)
    # The inverter model's pdc0 is its DC input limit: the AC limit divided by efficiency.
    ac_w = pvlib.inverter.pvwatts(
        pdc=dc_w, pdc0=p.ac_limit_kw * 1000 / p.eta_inv_nom, eta_inv_nom=p.eta_inv_nom,
    )
    return cell_temp, dc_w, ac_w


def model_system(inputs: pd.DataFrame, p: pd.Series, altitude_m: float) -> pd.DataFrame:
    usable = (
        inputs["poa_wm2_complete"]
        & inputs["ambient_c_complete"]
        & inputs["wind_ms_complete"]
        & inputs["solar_zenith_deg"].notna()
    )
    times = pd.DatetimeIndex(inputs["interval_start_utc"]).tz_localize("UTC") + MIDPOINT
    col = lambda name: pd.Series(inputs[name].to_numpy(), index=times).where(usable.to_numpy())
    sensor_poa = col("poa_wm2")
    temp_air, wind = col("ambient_c"), col("wind_ms")

    plane = to_array_plane(sensor_poa, col("solar_zenith_deg"), col("solar_azimuth_deg"), p, altitude_m)
    cell_temp, dc_w, ac_w = pvwatts(
        plane["effective_irradiance_wm2"], plane["poa_array_wm2"], temp_air, wind, p
    )
    _, _, ac_sensor_w = pvwatts(sensor_poa, sensor_poa, temp_air, wind, p)

    as_float = lambda s: np.asarray(s, dtype="float64")
    return pd.DataFrame(
        {
            "system_id": inputs["system_id"].to_numpy(),
            "interval_start_utc": inputs["interval_start_utc"].to_numpy(),
            "is_modeled": usable.to_numpy(),
            **{name: as_float(plane[name]) for name in plane.columns},
            "cell_temp_c": as_float(cell_temp),
            "modeled_dc_kw": as_float(dc_w) / 1000,
            "modeled_ac_kw": as_float(ac_w) / 1000,
            "modeled_ac_kw_sensor_plane": as_float(ac_sensor_w) / 1000,
        }
    )


@dg.asset(
    key=dg.AssetKey(["pvlib", "modeled_output"]),
    deps=[
        dg.AssetKey(["intermediate", "int_model_inputs_15m"]),
        dg.AssetKey(["intermediate", "int_system_parameters"]),
        dg.AssetKey(["seeds", "systems"]),
    ],
    group_name="pvlib",
    kinds={"python", "duckdb"},
    description="Array-plane irradiance (GTI-DIRINT from the POA sensor), cell temperature, "
    "and modeled DC and AC power per system and 15-minute interval.",
)
def modeled_output(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        params = con.sql("select * from intermediate.int_system_parameters").df().set_index("system_id")
        altitude = con.sql("select system_id, altitude_m from seeds.systems").df().set_index("system_id")
        inputs = con.sql(
            """
            select system_id, interval_start_utc, poa_wm2, ambient_c, wind_ms,
                   solar_zenith_deg, solar_azimuth_deg,
                   poa_wm2_complete, ambient_c_complete, wind_ms_complete
            from intermediate.int_model_inputs_15m
            order by system_id, interval_start_utc
            """
        ).df()

        frames = []
        for system_id, rows in inputs.groupby("system_id"):
            p = params.loc[system_id]
            missing = [name for name in REQUIRED_PARAMETERS if pd.isna(p.get(name))]
            if missing:
                raise ValueError(f"System {system_id} is missing parameters: {', '.join(missing)}")
            frames.append(model_system(rows.reset_index(drop=True), p,
                                       float(altitude.loc[system_id, "altitude_m"])))
        result = pd.concat(frames, ignore_index=True)

        con.execute("create schema if not exists pvlib")
        con.execute("create or replace table pvlib.modeled_output as select * from result")

    summary = result.groupby("system_id").agg(
        intervals=("is_modeled", "size"),
        modeled=("is_modeled", "sum"),
        modeled_mwh=("modeled_ac_kw", lambda s: s.sum() * 0.25 / 1000),
        sensor_plane_mwh=("modeled_ac_kw_sensor_plane", lambda s: s.sum() * 0.25 / 1000),
        max_ac_kw=("modeled_ac_kw", "max"),
    )
    context.log.info(f"\n{summary}")
    return dg.MaterializeResult(
        metadata={
            "row_count": len(result),
            "intervals_modeled": dg.MetadataValue.json(summary["modeled"].astype(int).to_dict()),
            "modeled_mwh": dg.MetadataValue.json(summary["modeled_mwh"].round(1).to_dict()),
            "sensor_plane_mwh": dg.MetadataValue.json(summary["sensor_plane_mwh"].round(1).to_dict()),
            "max_modeled_ac_kw": dg.MetadataValue.json(summary["max_ac_kw"].round(1).to_dict()),
            "parameters": dg.MetadataValue.json(
                params[REQUIRED_PARAMETERS].reset_index().to_dict(orient="records")
            ),
        }
    )
