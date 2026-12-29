{#
  NDCG@k from a list of graded relevance labels in ranked order.
  Same definition as generator/metrics.py:
    gain = 2^label - 1, discount = 1 / log2(position + 1), positions 1-based,
    NDCG = DCG / IDCG, and 0 when every label is 0 (no ideal ranking).
  Rounded to 6 decimals so results are stable across engines.

  Two implementations (adapter.dispatch):
  - DuckDB lists:       list_slice / list_transform (1-based position) / list_sum / list_sort
  - Databricks arrays:  slice / transform (0-based index, hence +2) / aggregate / array_sort
#}
{% macro dcg(labels_expr, k) -%}
  {{ return(adapter.dispatch('dcg')(labels_expr, k)) }}
{%- endmacro %}

{% macro default__dcg(labels_expr, k) -%}
  list_sum(list_transform(list_slice({{ labels_expr }}, 1, {{ k }}), lambda label, pos: (pow(2, label) - 1) / log2(pos + 1)))
{%- endmacro %}

{% macro databricks__dcg(labels_expr, k) -%}
  aggregate(transform(slice({{ labels_expr }}, 1, {{ k }}), (label, i) -> (pow(2, label) - 1) / log2(i + 2)), cast(0 as double), (acc, x) -> acc + x)
{%- endmacro %}

{% macro sorted_desc(labels_expr) -%}
  {{ return(adapter.dispatch('sorted_desc')(labels_expr)) }}
{%- endmacro %}

{% macro default__sorted_desc(labels_expr) -%}
  list_sort({{ labels_expr }}, 'DESC')
{%- endmacro %}

{% macro databricks__sorted_desc(labels_expr) -%}
  reverse(array_sort({{ labels_expr }}))
{%- endmacro %}

{% macro ndcg_at_k(labels_expr, k=10) -%}
  round(
    coalesce(
      {{ dcg(labels_expr, k) }} / nullif({{ dcg(sorted_desc(labels_expr), k) }}, 0),
      0
    ),
    6
  )
{%- endmacro %}
