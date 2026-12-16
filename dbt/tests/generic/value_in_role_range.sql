{#- Fails on values outside the plausible range for their role, from var sensor_ranges.
    Roles without a range are not checked. -#}
{% test value_in_role_range(model, column_name, role_column='role') %}
select {{ role_column }}, {{ column_name }}, *
from {{ model }}
where
    {%- for role, bounds in var('sensor_ranges').items() %}
    ({{ role_column }} = '{{ role }}' and {{ column_name }} not between {{ bounds[0] }} and {{ bounds[1] }})
    {%- if not loop.last %} or{% endif %}
    {%- endfor %}
{% endtest %}
