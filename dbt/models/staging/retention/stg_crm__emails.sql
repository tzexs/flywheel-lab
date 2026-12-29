select
    email_id,
    visitor_id,
    sent_at,
    cast(sent_at as date)   as sent_date,
    opened_at,
    clicked_at,
    campaign_type
from {{ sampled_source('crm', 'emails') }}
