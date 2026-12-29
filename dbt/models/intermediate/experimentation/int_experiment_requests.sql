-- Search requests that were part of an experiment, with their NDCG and outcomes.
-- Reads the conversion domain's ranking mart (a cross-DAG dependency in Airflow).
select
    experiment_id,
    variant,
    visitor_id,
    request_id,
    request_ts,
    request_date,
    ndcg_at_10,
    booked,
    revenue_eur
from {{ ref('fct_ranking_requests') }}
where experiment_id is not null
