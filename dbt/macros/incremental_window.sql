{#
  Date filter for incremental models.
  - Full build (first run or --full-refresh): no filter.
  - Incremental with vars start_date/end_date (Airflow passes the data interval):
      column between start_date and end_date
  - Incremental without vars: re-process the last `lookback_days` days, so late
    rows for recent days are picked up.
#}
{% macro incremental_window(column) -%}
  {#- column may be qualified ("bookings.booking_date"); {{ this }} has the bare name -#}
  {%- set this_column = column.split('.')[-1] -%}
  {%- if is_incremental() -%}
    {%- if var('start_date') and var('end_date') -%}
      {{ column }} between cast('{{ var("start_date") }}' as date) and cast('{{ var("end_date") }}' as date)
    {%- else -%}
      {{ column }} >= (select max({{ this_column }}) from {{ this }}) - interval {{ var('lookback_days') }} day
    {%- endif -%}
  {%- else -%}
    true
  {%- endif -%}
{%- endmacro %}
