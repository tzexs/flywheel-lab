{#
  The few places where DuckDB and Databricks SQL differ (phase 8, ADR 0020).
  Each macro uses adapter.dispatch: `default__` is the DuckDB version (unchanged from
  phases 1-7), `databricks__` is the Databricks SQL version. Everything else in the
  models is SQL both engines accept.
#}

{# Targets with full, unsampled data: local prod, and every Databricks target except
   databricks_dev (a Databricks job generates its own profile with its own target name). #}
{% macro is_prod_target() -%}
  {{ return(target.name == 'prod' or (target.type == 'databricks' and target.name != 'databricks_dev')) }}
{%- endmacro %}

{# Marts that Spark reads: Parquet files on DuckDB, ordinary Delta tables on Databricks
   (Spark reads Unity Catalog tables directly, so no file export is needed). #}
{% macro spark_mart_materialization() -%}
  {{ return('external' if target.type == 'duckdb' else 'table') }}
{%- endmacro %}

{# delete+insert is dbt-duckdb's day-replace; on Delta, merge on the same unique_key. #}
{% macro day_replace_strategy() -%}
  {{ return('delete+insert' if target.type == 'duckdb' else 'merge') }}
{%- endmacro %}

{# date + n days #}
{% macro add_days(date_expr, n) -%}
  {{ return(adapter.dispatch('add_days')(date_expr, n)) }}
{%- endmacro %}
{% macro default__add_days(date_expr, n) -%}
  {{ date_expr }} + {{ n }}
{%- endmacro %}
{% macro databricks__add_days(date_expr, n) -%}
  date_add({{ date_expr }}, {{ n }})
{%- endmacro %}

{# Deterministic 0..99 bucket for sampling. DuckDB's hash() is unsigned; Spark's hash()
   is a signed int, so it needs pmod to stay in 0..99. #}
{% macro hash_bucket(column) -%}
  {{ return(adapter.dispatch('hash_bucket')(column)) }}
{%- endmacro %}
{% macro default__hash_bucket(column) -%}
  hash({{ column }}) % 100
{%- endmacro %}
{% macro databricks__hash_bucket(column) -%}
  pmod(hash({{ column }}), 100)
{%- endmacro %}
