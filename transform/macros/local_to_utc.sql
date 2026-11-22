{#-
  The projects one custom macro. It turns a wall-clock timestamp in a named
  time zone into an instant. BigQuery and DuckDB spell this differently, so
  the difference lives here and nowhere else.
-#}
{% macro local_to_utc(column, tz) -%}
    {{ return(adapter.dispatch('local_to_utc')(column, tz)) }}
{%- endmacro %}

{% macro duckdb__local_to_utc(column, tz) -%}
    timezone({{ tz }}, {{ column }})
{%- endmacro %}

{% macro bigquery__local_to_utc(column, tz) -%}
    timestamp({{ column }}, {{ tz }})
{%- endmacro %}
