{#
    The project's one custom macro: a generic test that a set of columns is unique together.
    It is how every table's grain is enforced, e.g. (sensor_id, measured_at_utc) on the fact.
    Returns the offending keys, so a failure shows WHICH rows broke the grain.
#}
{% test unique_combination(model, columns) %}

select
    {{ columns | join(', ') }},
    count(*) as rows_with_this_key
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}
