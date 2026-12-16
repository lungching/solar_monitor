{#- Unit conversion to the pipeline's canonical units, keyed on the metadata `units` field.
    Units not listed pass through unchanged. -#}
{% macro to_canonical_value(value, units) -%}
    case {{ units }}
        when 'F' then ({{ value }} - 32) * 5.0 / 9.0
        when 'mph' then {{ value }} * 0.44704
        else {{ value }}
    end
{%- endmacro %}

{% macro to_canonical_unit(units) -%}
    case {{ units }}
        when 'F' then 'degC'
        when 'mph' then 'm/s'
        when 'kw' then 'kW'
        when 'W/m^2' then 'W/m2'
        else {{ units }}
    end
{%- endmacro %}
