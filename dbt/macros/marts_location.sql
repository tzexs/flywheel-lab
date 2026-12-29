{#
  location_root-style helper: where an external (Parquet) mart is written, per target.
    prod      -> <data>/lake/marts/<name>.parquet
    any other -> <data>/lake/marts_<target>/<name>.parquet
  Spark jobs (M4, M6) read these files. On Databricks (phase 8) the marts are plain
  Unity Catalog tables and Spark reads them directly, so this returns none there.
#}
{% macro marts_location(name) -%}
  {%- if target.type != 'duckdb' -%}{{ return(none) }}{%- endif -%}
  {%- set root = env_var('FLYWHEEL_DATA_DIR', '../data') ~ '/lake/' -%}
  {%- set folder = 'marts' if target.name == 'prod' else 'marts_' ~ target.name -%}
  {{ return(root ~ folder ~ '/' ~ name ~ '.parquet') }}
{%- endmacro %}
