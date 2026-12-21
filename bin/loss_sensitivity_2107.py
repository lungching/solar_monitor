"""How 2107's performance and hardware-adjusted indexes depend on the assumed losses,
inverter efficiency and temperature coefficient (decision 31). Recomputes DC and AC from
the stored effective irradiance and cell temperature over usable intervals, so clipping
is handled as in the pipeline. Run from the repo root after a full pipeline run."""
import duckdb, pvlib, pandas as pd
c=duckdb.connect('data/warehouse/solar_monitor.duckdb',read_only=True)
d=c.sql("""select f.measured_ac_kw, f.available_fraction, m.effective_irradiance_wm2 e, m.cell_temp_c t, f.modeled_ac_kw
 from marts.fct_performance_15m f join pvlib.modeled_output m using(system_id, interval_start_utc)
 where f.system_id=2107 and f.is_usable""").df()
def run(L=11.42, eta=0.96, gamma=-0.004):
    dc=pvlib.pvsystem.pvwatts_dc(d.e, d.t, 893e3, gamma)*(1-L/100)
    ac=pvlib.inverter.pvwatts(dc, 720e3/eta, eta)/1000
    return d.measured_ac_kw.sum()/ac.sum(), d.measured_ac_kw.sum()/(ac*d.available_fraction).sum(), ac.sum()
base=run()
print('check vs pipeline modeled', round(base[2]/d.modeled_ac_kw.sum(),4))
rows=[]
for label,kw in [('current: PVWatts defaults minus availability (11.42%), eta 0.96, gamma -0.40%/C',{}),
 ('no shading term (8.42%)',dict(L=8.42)),
 ('no shading or soiling (6.42%)',dict(L=6.42)),
 ('PVWatts full default incl. availability (14.08%)',dict(L=14.08)),
 ('eta 0.98 (TRIO-27.6 class)',dict(eta=0.98)),
 ('no shading + eta 0.98',dict(L=8.42,eta=0.98)),
 ('gamma -0.35%/C',dict(gamma=-0.0035)),
 ('gamma -0.45%/C',dict(gamma=-0.0045))]:
    pi,adj,_=run(**kw); rows.append((label,round(pi,3),round(adj,3)))
print(pd.DataFrame(rows,columns=['scenario','performance_index','hardware_adjusted']).to_string(index=False))
