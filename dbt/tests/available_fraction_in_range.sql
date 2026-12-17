-- The shares of the plant's strings lost to inverters off and to strings down are each
-- at least 0, and what remains available lies between 0 and 1.
select system_id, interval_start_utc, inverters_off_fraction, strings_missing_fraction, available_fraction
from {{ ref('fct_performance_15m') }}
where available_fraction < 0 or available_fraction > 1
   or inverters_off_fraction < 0 or strings_missing_fraction < 0
