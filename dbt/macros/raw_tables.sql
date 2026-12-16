{#- The landed tables each staging model reads. Adding a system or file means adding it
    here and in models/staging/_sources.yml (and to the `sources` seed). -#}

{% macro raw_measurement_tables() -%}
    {{ return([
        '2107_electrical',
        '2107_environment',
        '2107_irradiance',
        '2107_meter_15m',
    ]) }}
{%- endmacro %}

{% macro raw_system_ids() -%}
    {{ return([2107]) }}
{%- endmacro %}
