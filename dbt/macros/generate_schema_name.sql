{#
  Use the custom schema name as-is (staging, intermediate, marts, reference).
  Each target writes to its own DuckDB file, so schema prefixes per target are
  not needed to keep dev and prod apart (DuckDB). On Databricks they are.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- set name = custom_schema_name if custom_schema_name is not none else target.schema -%}
  {#- Databricks: one catalog for every target, so the dev target gets a prefix
      (dev_marts) instead of a file of its own. -#}
  {%- if target.type == 'databricks' and target.name == 'databricks_dev' -%}
    dev_{{ name }}
  {%- else -%}
    {{ name }}
  {%- endif -%}
{%- endmacro %}
