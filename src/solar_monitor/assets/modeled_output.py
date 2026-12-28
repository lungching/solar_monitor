"""Expected output from pvlib: measured POA irradiance, moved to the array's plane, into PVWatts.

The POA sensor reading is not quite the light the array's cells receive, so for each
15-minute interval:

  1. If the sensor loses light to its own glass at glancing angles (2107; decision 22),
     undo that, to get the irradiance on the sensor's plane. 9068's thermopile
     pyranometers respond almost ideally at any angle, so their reading is used as is.
  2. GTI-DIRINT: split the sensor-plane irradiance into the sun's direct (DNI) and
     diffuse (DHI) components and the matching horizontal total (GHI). It inverts the
     usual transposition: given what a tilted plane received, estimate the sky.
  3. Transpose that sky onto the array's plane (Perez model).
       fixed (2107):        one plane, from system_parameters. The sensor faces about 14
                            degrees west of the array (bin/geometry_test.py).
       single_axis (9068):  the sensors ride on the trackers, so the sensor plane is the
                            plant's median tracker angle. The expected plant tracks
                            ideally (pvlib singleaxis with the plant's max_angle and
                            backtracking; decision 29); the plant's median angle and each
                            tracker's own measured angle give what the equipment did
                            (decision 27).
  4. Row-to-row shading (single_axis; decision 26): 9068's trackers don't backtrack, so at
     low sun each row shades the next. pvlib's shaded_fraction1d gives the shaded share of
     a tracker's width from its angle and the ground coverage ratio (gcr), and that share
     of the direct light is lost. The sensor sits above the shade and can't see it.
  5. Apply the array's reflection loss: the "effective irradiance" its cells absorb.
  6. Cell temperature (SAPM): from ambient and wind (2107), or from the back-of-module
     thermocouples (9068).
  7. DC power: pvwatts_dc from effective irradiance, scaled by DC losses.
  8. AC power: PVWatts inverter model, clipped at the plant's AC limit.

Outputs, per system and interval (equal for a fixed plant where marked):
  modeled_ac_kw                     the expected plant: every tracker at the ideal angle,
                                    with row shading
  modeled_ac_kw_plant_angle         every tracker at the plant's measured median angle
                                    (fixed: equal); the gap to modeled_ac_kw is plant-wide
                                    pointing error, such as a controller clock
  modeled_ac_kw_measured_angles     each tracker at its own measured angle (fixed: equal);
                                    the gap to modeled_ac_kw_plant_angle is single trackers
  modeled_ac_kw_no_row_shading      every tracker at the ideal angle without row shading
                                    (fixed: equal); the gap to modeled_ac_kw is row shading
  modeled_ac_kw_sensor_plane        the raw sensor reading straight into PVWatts, the
                                    model before any plane correction

Also writes pvlib.tracker_irradiance_15m: for each tracker and interval where its own angle
changes what it absorbs by more than 0.1%, the ratio of its effective irradiance to a
tracker at the plant's angle. The tracker health mart turns that into lost energy.

Reads intermediate.int_model_inputs_15m, intermediate.int_system_parameters,
intermediate.int_tracker_status_15m and seeds.systems. An interval is modeled only when
every input its system needs is complete; otherwise its outputs are null.
"""

import dagster as dg
import duckdb
import numpy as np
import pandas as pd
import pvlib
from pvlib import atmosphere, iam, irradiance, shading, tracking

from solar_monitor import config

COMMON_PARAMETERS = [
    "dc_capacity_kw", "ac_limit_kw", "dc_losses_pct", "eta_inv_nom", "gamma_pdc", "albedo",
    "sensor_iam_correction",
]
MOUNT_PARAMETERS = {
    "fixed": ["surface_tilt", "surface_azimuth", "sensor_tilt", "sensor_azimuth"],
    "single_axis": ["axis_tilt", "axis_azimuth", "gcr", "max_angle", "backtrack"],
}
CELL_TEMPERATURE_PARAMETERS = {
    "ambient_wind": ["sapm_a", "sapm_b", "sapm_delta_t"],
    "module": ["sapm_delta_t"],
}
CELL_TEMPERATURE_INPUTS = {"ambient_wind": ["ambient_c", "wind_ms"], "module": ["module_temp_c"]}
MOUNT_INPUTS = {"fixed": [], "single_axis": ["tracker_angle_deg"]}

# The grid is interval-start labeled; sun angles are already at interval midpoints.
MIDPOINT = pd.Timedelta(minutes=7.5)
# A tracker within this many degrees of the plant's angle is modeled at the plant's angle.
SAME_ANGLE_DEG = 0.5

# Hemispherical diffuse reflection factors depend only on tilt; tabulated once per degree.
_TILTS = np.arange(0, 91)
_MARION = iam.marion_diffuse("physical", surface_tilt=_TILTS)


def marion(tilt) -> tuple:
    tilt = np.clip(np.asarray(tilt, dtype="float64"), 0, 90)
    return np.interp(tilt, _TILTS, _MARION["sky"]), np.interp(tilt, _TILTS, _MARION["ground"])


def absorbed(parts: pd.DataFrame, aoi, tilt, beam_kept=1.0) -> pd.Series:
    """Light a glass-covered plane absorbs: beam (times any share left unshaded) scaled by
    pvlib's physical IAM at its angle of incidence, sky and ground diffuse by the matching
    hemispherical averages."""
    sky, ground = marion(tilt)
    return (
        parts["poa_direct"] * beam_kept * iam.physical(aoi)
        + parts["poa_sky_diffuse"] * sky
        + parts["poa_ground_diffuse"] * ground
    )


class Sky:
    """Steps 1-2: the sensor reading turned into sky components, and step 3: transposition."""

    def __init__(self, sensor_poa, zenith, azimuth, sensor_tilt, sensor_azimuth, p, altitude_m):
        self.zenith, self.azimuth, self.albedo = zenith, azimuth, p.albedo
        times = sensor_poa.index
        self.dni_extra = irradiance.get_extra_radiation(times)
        self.airmass = atmosphere.get_relative_airmass(zenith)
        pressure = atmosphere.alt2pres(altitude_m)
        aoi_sensor = irradiance.aoi(sensor_tilt, sensor_azimuth, zenith, azimuth)

        def decompose(poa):
            sky = irradiance.gti_dirint(
                poa, aoi_sensor, zenith, azimuth, times, sensor_tilt, sensor_azimuth,
                pressure=pressure, albedo=p.albedo,
            )
            return sky.fillna({"ghi": 0, "dni": 0, "dhi": 0}).where(poa.notna())

        poa_sensor = sensor_poa
        if p.sensor_iam_correction:
            # The sensor reports what its glass lets through. Estimate the sky from the
            # raw reading, see how much that sky would lose to reflection on the sensor,
            # scale the reading up by that, and decompose again. Two passes settle it.
            for _ in range(2):
                self.sky = decompose(poa_sensor)
                parts = self.plane(sensor_tilt, sensor_azimuth)
                kept = absorbed(parts, aoi_sensor, sensor_tilt) / parts["poa_global"]
                poa_sensor = sensor_poa / kept.where(kept > 0.2).fillna(1.0)
        self.sky = decompose(poa_sensor)

    def plane(self, tilt, azimuth) -> pd.DataFrame:
        return irradiance.get_total_irradiance(
            tilt, azimuth, self.zenith, self.azimuth,
            self.sky["dni"], self.sky["ghi"], self.sky["dhi"],
            dni_extra=self.dni_extra, airmass=self.airmass, albedo=self.albedo, model="perez",
        )


def tracker_effective(sky: Sky, angle, p, shade=True) -> tuple:
    """Steps 3-5 for trackers at `angle` (degrees, negative faces east): plane-of-array
    global and effective irradiance, with row shading on the direct light."""
    surface = tracking.calc_surface_orientation(angle, axis_tilt=p.axis_tilt, axis_azimuth=p.axis_azimuth)
    parts = sky.plane(surface["surface_tilt"], surface["surface_azimuth"])
    aoi = irradiance.aoi(surface["surface_tilt"], surface["surface_azimuth"], sky.zenith, sky.azimuth)
    beam_kept = 1.0
    if shade:
        shaded = shading.shaded_fraction1d(
            sky.zenith, sky.azimuth, p.axis_azimuth, angle,
            collector_width=1.0, pitch=1.0 / p.gcr, axis_tilt=p.axis_tilt,
        ).fillna(0)
        beam_kept = 1 - shaded
    return parts["poa_global"], absorbed(parts, aoi, surface["surface_tilt"], beam_kept)


def pvwatts(effective_irradiance, cell_temp, p):
    """Steps 7-8: DC and AC power in watts."""
    dc_w = pvlib.pvsystem.pvwatts_dc(
        effective_irradiance=effective_irradiance, temp_cell=cell_temp,
        pdc0=p.dc_capacity_kw * 1000, gamma_pdc=p.gamma_pdc,
    ) * (1 - p.dc_losses_pct / 100)
    # The inverter model's pdc0 is its DC input limit: the AC limit divided by efficiency.
    ac_w = pvlib.inverter.pvwatts(
        pdc=dc_w, pdc0=p.ac_limit_kw * 1000 / p.eta_inv_nom, eta_inv_nom=p.eta_inv_nom,
    )
    return dc_w, ac_w


def cell_temperature(method, poa_global, col, p):
    """Step 6."""
    if method == "ambient_wind":
        return pvlib.temperature.sapm_cell(
            poa_global=poa_global, temp_air=col("ambient_c"), wind_speed=col("wind_ms"),
            a=p.sapm_a, b=p.sapm_b, deltaT=p.sapm_delta_t,
        )
    return pvlib.temperature.sapm_cell_from_module(
        module_temperature=col("module_temp_c"), poa_global=poa_global, deltaT=p.sapm_delta_t,
    )


def model_system(inputs, p, system, trackers=None):
    mount, method = system.mount_type, system.cell_temperature_method
    needed = ["poa_wm2"] + CELL_TEMPERATURE_INPUTS[method] + MOUNT_INPUTS[mount]
    usable = inputs["solar_zenith_deg"].notna()
    for name in needed:
        usable &= inputs[f"{name}_complete"]
    times = pd.DatetimeIndex(inputs["interval_start_utc"]).tz_localize("UTC") + MIDPOINT
    usable_np = usable.to_numpy()
    col = lambda name: pd.Series(inputs[name].to_numpy(dtype="float64"), index=times).where(usable_np)
    sensor_poa = col("poa_wm2")
    zenith, azimuth = col("solar_zenith_deg"), col("solar_azimuth_deg")
    known = sensor_poa.notna()
    # Below the horizon Perez has no airmass and returns NaN: no light, so 0.
    clean = lambda s: s.fillna(0).clip(lower=0).where(known)
    tracker_rows = None

    if mount == "fixed":
        sky = Sky(sensor_poa, zenith, azimuth, p.sensor_tilt, p.sensor_azimuth, p, system.altitude_m)
        parts = sky.plane(p.surface_tilt, p.surface_azimuth)
        aoi = irradiance.aoi(p.surface_tilt, p.surface_azimuth, zenith, azimuth)
        poa_array = clean(parts["poa_global"])
        effective = clean(absorbed(parts, aoi, p.surface_tilt))
        effective_measured = effective_unshaded = effective_plant = effective
    else:
        plant_angle = col("tracker_angle_deg")
        surface = tracking.calc_surface_orientation(plant_angle, axis_tilt=p.axis_tilt, axis_azimuth=p.axis_azimuth)
        sky = Sky(sensor_poa, zenith, azimuth, surface["surface_tilt"], surface["surface_azimuth"],
                  p, system.altitude_m)
        poa_array, effective_plant = (clean(s) for s in tracker_effective(sky, plant_angle, p))
        # The expected plant: where the trackers should point. At night singleaxis gives
        # no angle; nothing is absorbed then, so any angle will do.
        ideal_angle = tracking.singleaxis(
            zenith, azimuth, axis_tilt=p.axis_tilt, axis_azimuth=p.axis_azimuth,
            max_angle=p.max_angle, backtrack=bool(p.backtrack), gcr=p.gcr,
        )["tracker_theta"].fillna(0).where(known)
        effective = clean(tracker_effective(sky, ideal_angle, p)[1])
        effective_unshaded = clean(tracker_effective(sky, ideal_angle, p, shade=False)[1])

        # Each tracker at its own angle. Trackers with no reading count as at the plant's
        # angle; ones within SAME_ANGLE_DEG of it are the plant's effective irradiance.
        angles = trackers.reindex(inputs["interval_start_utc"]).set_axis(times)
        total = pd.Series(0.0, index=times)
        rows = []
        for metric_id in angles.columns:
            own = angles[metric_id]
            differs = (own - plant_angle).abs() > SAME_ANGLE_DEG
            mine = effective_plant.copy()
            if differs.any():
                idx = differs[differs].index
                sub = Sky.__new__(Sky)
                sub.__dict__ = {
                    "zenith": zenith[idx], "azimuth": azimuth[idx], "albedo": p.albedo,
                    "dni_extra": sky.dni_extra[idx], "airmass": sky.airmass[idx], "sky": sky.sky.loc[idx],
                }
                mine.loc[idx] = clean(tracker_effective(sub, own[idx], p)[1])[idx]
                ratio = (mine[idx] / effective_plant[idx]).where(effective_plant[idx] > 1)
                keep = ratio.notna() & ((ratio - 1).abs() > 0.001)
                if keep.any():
                    rows.append(pd.DataFrame({
                        "metric_id": metric_id,
                        "interval_start_utc": (idx[keep.to_numpy()] - MIDPOINT).tz_localize(None),
                        "angle_deg": own[idx][keep].to_numpy(),
                        "plant_angle_deg": plant_angle[idx][keep].to_numpy(),
                        "irradiance_ratio": ratio[keep].to_numpy(),
                    }))
            total += mine.fillna(0)
        effective_measured = (total / angles.shape[1]).where(effective_plant.notna())
        if rows:
            tracker_rows = pd.concat(rows, ignore_index=True)
            tracker_rows.insert(0, "system_id", int(inputs["system_id"].iloc[0]))

    cell_temp = cell_temperature(method, poa_array, col, p)
    dc_w, ac_w = pvwatts(effective, cell_temp, p)
    _, ac_plant_w = pvwatts(effective_plant, cell_temp, p)
    _, ac_measured_w = pvwatts(effective_measured, cell_temp, p)
    _, ac_unshaded_w = pvwatts(effective_unshaded, cell_temp, p)
    _, ac_sensor_w = pvwatts(sensor_poa, cell_temperature(method, sensor_poa, col, p), p)

    f = lambda s: np.asarray(s, dtype="float64")
    sky_parts = sky.sky.reindex(times)
    result = pd.DataFrame({
        "system_id": inputs["system_id"].to_numpy(),
        "interval_start_utc": inputs["interval_start_utc"].to_numpy(),
        "is_modeled": usable_np,
        "ghi_est_wm2": f(sky_parts["ghi"]),
        "dni_est_wm2": f(sky_parts["dni"]),
        "dhi_est_wm2": f(sky_parts["dhi"]),
        "poa_array_wm2": f(poa_array),
        "effective_irradiance_wm2": f(effective),
        "effective_irradiance_plant_angle_wm2": f(effective_plant),
        "effective_irradiance_measured_angles_wm2": f(effective_measured),
        "effective_irradiance_no_row_shading_wm2": f(effective_unshaded),
        "cell_temp_c": f(cell_temp),
        "modeled_dc_kw": f(dc_w) / 1000,
        "modeled_ac_kw": f(ac_w) / 1000,
        "modeled_ac_kw_plant_angle": f(ac_plant_w) / 1000,
        "modeled_ac_kw_measured_angles": f(ac_measured_w) / 1000,
        "modeled_ac_kw_no_row_shading": f(ac_unshaded_w) / 1000,
        "modeled_ac_kw_sensor_plane": f(ac_sensor_w) / 1000,
    })
    return result, tracker_rows


MODEL_INPUTS = [
    dg.AssetKey(["intermediate", "int_model_inputs_15m"]),
    dg.AssetKey(["intermediate", "int_system_parameters"]),
    dg.AssetKey(["intermediate", "int_tracker_status_15m"]),
    dg.AssetKey(["seeds", "systems"]),
]


@dg.multi_asset(
    name="modeled_output",
    specs=[
        dg.AssetSpec(
            key=dg.AssetKey(["pvlib", "modeled_output"]),
            deps=MODEL_INPUTS,
            group_name="pvlib",
            kinds={"python", "duckdb"},
            description="Array-plane irradiance (GTI-DIRINT from the POA sensor; trackers at the ideal, "
            "plant and own angles, with row shading), cell temperature, and modeled DC and AC power "
            "per system and 15-minute interval.",
        ),
        dg.AssetSpec(
            key=dg.AssetKey(["pvlib", "tracker_irradiance_15m"]),
            deps=MODEL_INPUTS,
            group_name="pvlib",
            kinds={"python", "duckdb"},
            description="Each tracker's effective irradiance relative to a tracker at the plant's angle, "
            "where its own angle changes it by more than 0.1%.",
        ),
    ],
)
def modeled_output(context: dg.AssetExecutionContext):
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        con.execute("set memory_limit = '1GB'")
        params = con.sql("select * from intermediate.int_system_parameters").df().set_index("system_id")
        systems = con.sql(
            "select system_id, altitude_m, mount_type, cell_temperature_method from seeds.systems"
        ).df().set_index("system_id")
        inputs = con.sql(
            """
            select system_id, interval_start_utc, solar_zenith_deg, solar_azimuth_deg,
                   poa_wm2, ambient_c, wind_ms, module_temp_c, tracker_angle_deg,
                   poa_wm2_complete, ambient_c_complete, wind_ms_complete,
                   module_temp_c_complete, tracker_angle_deg_complete
            from intermediate.int_model_inputs_15m
            order by system_id, interval_start_utc
            """
        ).df()

        frames, tracker_frames = [], []
        for system_id, rows in inputs.groupby("system_id"):
            p, system = params.loc[system_id], systems.loc[system_id]
            needed = (COMMON_PARAMETERS + MOUNT_PARAMETERS[system.mount_type]
                      + CELL_TEMPERATURE_PARAMETERS[system.cell_temperature_method])
            missing = [name for name in needed if pd.isna(p.get(name))]
            if missing:
                raise ValueError(f"System {system_id} is missing parameters: {', '.join(missing)}")
            trackers = None
            if system.mount_type == "single_axis":
                # One column per tracker, pivoted in DuckDB (10 million long rows would
                # need several GB in pandas). Readings that aren't complete are missing.
                trackers = con.sql(
                    f"""
                    pivot (
                        select interval_start_utc, metric_id,
                               case when status <> 'no_data' then angle_deg end as angle_deg
                        from intermediate.int_tracker_status_15m
                        where system_id = {int(system_id)}
                    )
                    on metric_id using first(angle_deg)
                    group by interval_start_utc
                    order by interval_start_utc
                    """
                ).df().set_index("interval_start_utc")
                trackers = trackers.astype("float32")
                context.log.info(f"System {system_id}: {trackers.shape[1]} trackers")
            result, tracker_rows = model_system(rows.reset_index(drop=True), p, system, trackers)
            frames.append(result)
            if tracker_rows is not None:
                tracker_frames.append(tracker_rows)
        result = pd.concat(frames, ignore_index=True)
        tracker_result = (
            pd.concat(tracker_frames, ignore_index=True) if tracker_frames else
            pd.DataFrame({"system_id": pd.Series(dtype="int64"), "metric_id": pd.Series(dtype="int64"),
                          "interval_start_utc": pd.Series(dtype="datetime64[us]"),
                          "angle_deg": pd.Series(dtype="float64"), "plant_angle_deg": pd.Series(dtype="float64"),
                          "irradiance_ratio": pd.Series(dtype="float64")})
        )

        con.execute("create schema if not exists pvlib")
        con.execute("create or replace table pvlib.modeled_output as select * from result")
        con.execute("create or replace table pvlib.tracker_irradiance_15m as select * from tracker_result")

    energy = lambda s: s.sum() * 0.25 / 1000
    summary = result.groupby("system_id").agg(
        intervals=("is_modeled", "size"),
        modeled=("is_modeled", "sum"),
        modeled_mwh=("modeled_ac_kw", energy),
        plant_angle_mwh=("modeled_ac_kw_plant_angle", energy),
        measured_angles_mwh=("modeled_ac_kw_measured_angles", energy),
        no_row_shading_mwh=("modeled_ac_kw_no_row_shading", energy),
        sensor_plane_mwh=("modeled_ac_kw_sensor_plane", energy),
        max_ac_kw=("modeled_ac_kw", "max"),
    )
    context.log.info(f"\n{summary}")
    meta = lambda column, digits=1: dg.MetadataValue.json(summary[column].round(digits).to_dict())
    yield dg.MaterializeResult(
        asset_key=["pvlib", "modeled_output"],
        metadata={
            "row_count": len(result),
            "intervals_modeled": dg.MetadataValue.json(summary["modeled"].astype(int).to_dict()),
            "modeled_mwh": meta("modeled_mwh"),
            "plant_angle_mwh": meta("plant_angle_mwh"),
            "measured_angles_mwh": meta("measured_angles_mwh"),
            "no_row_shading_mwh": meta("no_row_shading_mwh"),
            "sensor_plane_mwh": meta("sensor_plane_mwh"),
            "max_modeled_ac_kw": meta("max_ac_kw"),
        }
    )
    yield dg.MaterializeResult(
        asset_key=["pvlib", "tracker_irradiance_15m"],
        metadata={"row_count": len(tracker_result)},
    )
