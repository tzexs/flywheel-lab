select
    session_id,
    visitor_id,
    started_at,
    cast(started_at as date)        as session_date,
    channel,
    campaign_id
from {{ sampled_source('product', 'sessions') }}
