{{ config(materialized='table') }}
-- Adds NDCG@10 to each search request (see macros/ndcg.sql).
select
    request_id,
    visitor_id,
    session_id,
    request_ts,
    request_date,
    destination,
    query,
    experiment_id,
    variant,
    {{ ndcg_at_k('relevance_labels', 10) }}     as ndcg_at_10
from {{ ref('stg_product__search_requests') }}
