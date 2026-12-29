{#
  sampled_ref / sampled_source: in non-prod targets (not prod / databricks), read only a deterministic
  sample of visitors: hash(visitor_id) % 100 < var('sample_pct').

  Sampling by the same key everywhere keeps joins consistent: a sampled
  visitor keeps all their sessions, requests, clicks and bookings.
  Disable with --vars '{sampling_enabled: false}'. Prod is never sampled.

  Usage:  from {{ sampled_source('product', 'bookings') }} as bookings
#}

{% macro sampling_active() -%}
  {{ return(not is_prod_target() and var('sampling_enabled', true)) }}
{%- endmacro %}

{% macro sample_relation(relation, column='visitor_id') -%}
  {%- if sampling_active() -%}
    (select * from {{ relation }} where {{ hash_bucket(column) }} < {{ var('sample_pct', 10) }})
  {%- else -%}
    {{ relation }}
  {%- endif -%}
{%- endmacro %}

{% macro sampled_source(source_name, table_name, column='visitor_id') -%}
  {{ sample_relation(source(source_name, table_name), column) }}
{%- endmacro %}

{% macro sampled_ref(model_name, column='visitor_id') -%}
  {{ sample_relation(ref(model_name), column) }}
{%- endmacro %}
