select
    visitor_id,
    first_seen_at,
    cast(first_seen_at as date)     as first_seen_date,
    country,
    device,
    acquisition_channel,
    campaign_id                     as acquisition_campaign_id
from {{ sampled_source('product', 'visitors') }}
