-- relevance_labels is hidden ground truth from the generator (real logs would
-- not have it); it is what makes NDCG computable in this project.
select
    request_id,
    visitor_id,
    session_id,
    ts                              as request_ts,
    cast(ts as date)                as request_date,
    destination,
    query,
    experiment_id,
    variant,
    ranked_activity_ids,
    relevance_labels
from {{ sampled_source('product', 'search_requests') }}
