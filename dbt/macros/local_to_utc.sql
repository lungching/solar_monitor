{#-
    Convert a local wall-clock timestamp to a UTC timestamp (without time zone).

    Returns null when the local time is ambiguous or never happened (decision 9:
    the equivalent of pandas `ambiguous="NaT"`):
      - a skipped spring-forward time (02:30 on the March change day) doesn't
        survive the round trip back to local time;
      - a repeated fall-back time (01:30 on the November change day) is also the
        local time of the instant one hour earlier or later.
-#}
{% macro local_to_utc(local_ts, tz) -%}
    {%- set guess -%}timezone('UTC', timezone({{ tz }}, {{ local_ts }})){%- endset -%}
    case
        when {{ utc_to_local(guess, tz) }} <> {{ local_ts }} then null
        when {{ utc_to_local('(' ~ guess ~ ') - interval 1 hour', tz) }} = {{ local_ts }} then null
        when {{ utc_to_local('(' ~ guess ~ ') + interval 1 hour', tz) }} = {{ local_ts }} then null
        else {{ guess }}
    end
{%- endmacro %}

{#- UTC timestamp (without time zone) to local wall-clock time in `tz`. -#}
{% macro utc_to_local(utc_ts, tz) -%}
    timezone({{ tz }}, timezone('UTC', {{ utc_ts }}))
{%- endmacro %}
