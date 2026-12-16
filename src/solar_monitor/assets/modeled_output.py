"""Expected output from pvlib (decision 5): measured POA irradiance into PVWatts.

For each 15-minute interval:
  1. cell temperature from ambient temperature and wind (SAPM model)
  2. DC power: pvwatts_dc, scaled by DC losses
  3. AC power: PVWatts inverter model, clipped at the plant's AC limit

Reads intermediate.int_model_inputs_15m and intermediate.int_system_parameters; writes
pvlib.modeled_output, which dbt reads as a source for the performance marts. An interval
is modeled only when every input it needs is complete; otherwise its outputs are null.
"""

import dagster as dg
import duckdb
import numpy as np
import pandas as pd
import pvlib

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
]


def model_system(inputs: pd.DataFrame, p: pd.Series) -> pd.DataFrame:
    """Model one system. `inputs` has poa_wm2, ambient_c, wind_ms and their _complete flags."""
    usable = inputs["poa_wm2_complete"] & inputs["ambient_c_complete"] & inputs["wind_ms_complete"]
    poa = inputs["poa_wm2"].where(usable)

    cell_temp = pvlib.temperature.sapm_cell(
        poa_global=poa,
        temp_air=inputs["ambient_c"].where(usable),
        wind_speed=inputs["wind_ms"].where(usable),
        a=p.sapm_a,
        b=p.sapm_b,
        deltaT=p.sapm_delta_t,
    )
    # pvlib works in watts; the pipeline reports kW.
    dc_w = pvlib.pvsystem.pvwatts_dc(
        effective_irradiance=poa,
        temp_cell=cell_temp,
        pdc0=p.dc_capacity_kw * 1000,
        gamma_pdc=p.gamma_pdc,
    ) * (1 - p.dc_losses_pct / 100)
    # The inverter model's pdc0 is its DC input limit: the AC limit divided by efficiency.
    ac_w = pvlib.inverter.pvwatts(
        pdc=dc_w,
        pdc0=p.ac_limit_kw * 1000 / p.eta_inv_nom,
        eta_inv_nom=p.eta_inv_nom,
    )

    return pd.DataFrame(
        {
            "system_id": inputs["system_id"].to_numpy(),
            "interval_start_utc": inputs["interval_start_utc"].to_numpy(),
            "is_modeled": usable.to_numpy(),
            "cell_temp_c": np.asarray(cell_temp, dtype="float64"),
            "modeled_dc_kw": np.asarray(dc_w, dtype="float64") / 1000,
            "modeled_ac_kw": np.asarray(ac_w, dtype="float64") / 1000,
        }
    )


@dg.asset(
    key=dg.AssetKey(["pvlib", "modeled_output"]),
    deps=[
        dg.AssetKey(["intermediate", "int_model_inputs_15m"]),
        dg.AssetKey(["intermediate", "int_system_parameters"]),
    ],
    group_name="pvlib",
    kinds={"python", "duckdb"},
    description="Modeled cell temperature, DC and AC power per system and 15-minute interval.",
)
def modeled_output(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        params = con.sql("select * from intermediate.int_system_parameters").df().set_index("system_id")
        inputs = con.sql(
            """
            select system_id, interval_start_utc, poa_wm2, ambient_c, wind_ms,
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
            frames.append(model_system(rows.reset_index(drop=True), p))
        result = pd.concat(frames, ignore_index=True)

        con.execute("create schema if not exists pvlib")
        con.execute("create or replace table pvlib.modeled_output as select * from result")

    summary = result.groupby("system_id").agg(
        intervals=("is_modeled", "size"),
        modeled=("is_modeled", "sum"),
        modeled_mwh=("modeled_ac_kw", lambda s: s.sum() * 0.25 / 1000),
        max_ac_kw=("modeled_ac_kw", "max"),
    )
    context.log.info(f"\n{summary}")
    return dg.MaterializeResult(
        metadata={
            "row_count": len(result),
            "intervals_modeled": dg.MetadataValue.json(summary["modeled"].astype(int).to_dict()),
            "modeled_mwh": dg.MetadataValue.json(summary["modeled_mwh"].round(1).to_dict()),
            "max_modeled_ac_kw": dg.MetadataValue.json(summary["max_ac_kw"].round(1).to_dict()),
            "parameters": dg.MetadataValue.json(
                params[REQUIRED_PARAMETERS].reset_index().to_dict(orient="records")
            ),
        }
    )
