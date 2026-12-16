"""Sun position for every system and 15-minute interval (decision 17).

pvlib can't run inside dbt, so this is a Python asset between the dbt staging and
intermediate layers. It reads the interval spine and site locations dbt built, and
writes pvlib.solar_position, which dbt reads as a source.
"""

import dagster as dg
import duckdb
import pandas as pd
import pvlib

from solar_monitor import config

# The grid is interval-start labeled, so the sun's position halfway through the interval
# best represents a 15-minute average.
MIDPOINT = pd.Timedelta(minutes=7.5)


@dg.asset(
    key=dg.AssetKey(["pvlib", "solar_position"]),
    deps=[dg.AssetKey(["staging", "stg_interval_spine_15m"]), dg.AssetKey(["seeds", "systems"])],
    group_name="pvlib",
    kinds={"python", "duckdb"},
    description="Apparent sun elevation, zenith and azimuth at each 15-minute interval's "
    "midpoint. Physics only: day/night thresholds are dbt vars.",
)
def solar_position(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    with duckdb.connect(str(config.WAREHOUSE_PATH)) as con:
        spine = con.sql(
            """
            select sp.system_id, sp.interval_start_utc, s.latitude, s.longitude, s.altitude_m
            from staging.stg_interval_spine_15m as sp
            join seeds.systems as s using (system_id)
            order by sp.system_id, sp.interval_start_utc
            """
        ).df()

        frames = []
        for system_id, rows in spine.groupby("system_id"):
            midpoints = pd.DatetimeIndex(rows["interval_start_utc"]).tz_localize("UTC") + MIDPOINT
            site = rows.iloc[0]
            sun = pvlib.solarposition.get_solarposition(
                midpoints, site.latitude, site.longitude, altitude=site.altitude_m
            )
            frames.append(
                pd.DataFrame(
                    {
                        "system_id": system_id,
                        "interval_start_utc": rows["interval_start_utc"].to_numpy(),
                        "position_time_utc": midpoints.tz_localize(None),
                        "solar_elevation_deg": sun["apparent_elevation"].to_numpy(),
                        "solar_zenith_deg": sun["apparent_zenith"].to_numpy(),
                        "solar_azimuth_deg": sun["azimuth"].to_numpy(),
                    }
                )
            )
        result = pd.concat(frames, ignore_index=True)

        con.execute("create schema if not exists pvlib")
        con.execute("create or replace table pvlib.solar_position as select * from result")

    per_system = result.groupby("system_id")["solar_elevation_deg"].agg(["count", "max"])
    return dg.MaterializeResult(
        metadata={
            "row_count": len(result),
            "rows_per_system": dg.MetadataValue.json(per_system["count"].to_dict()),
            "max_elevation_deg": dg.MetadataValue.json(per_system["max"].round(2).to_dict()),
        }
    )
