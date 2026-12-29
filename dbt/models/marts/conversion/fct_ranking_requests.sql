{{ config(materialized=spark_mart_materialization(), location=marts_location('fct_ranking_requests')) }}
-- Grain: one row per search request.
-- Outcomes (clicks, bookings, revenue) are attributed to the request that led to
-- them via bookings.request_id. revenue_eur is NET revenue (our take), in EUR.
-- Also written as Parquet for the PySpark experiment analysis (M4).
select
    requests.request_id,
    requests.visitor_id,
    requests.session_id,
    requests.request_ts,
    requests.request_date,
    requests.destination,
    requests.query,
    requests.experiment_id,
    requests.variant,
    requests.ndcg_at_10,
    coalesce(outcomes.n_clicks, 0)              as n_clicks,
    coalesce(outcomes.n_bookings, 0) > 0        as booked,
    coalesce(outcomes.n_bookings, 0)            as n_bookings,
    coalesce(outcomes.gmv_eur, 0)               as gmv_eur,
    coalesce(outcomes.net_revenue_eur, 0)       as revenue_eur
from {{ ref('int_search_requests_scored') }} as requests
left join {{ ref('int_request_outcomes') }} as outcomes
    on requests.request_id = outcomes.request_id
