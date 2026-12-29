-- Campaigns from both platforms in one shape. Objectives are mapped to a small,
-- platform-neutral vocabulary.
select
    campaign_id,
    campaign_name,
    'google_ads'                        as platform,
    lower(advertising_channel_type)     as objective,
    lower(campaign_status)              as status
from {{ source('google_ads', 'campaigns') }}

union all

select
    id                                  as campaign_id,
    name                                as campaign_name,
    'meta_ads'                          as platform,
    lower(replace(objective, 'OUTCOME_', '')) as objective,
    lower(status)                       as status
from {{ source('meta_ads', 'campaigns') }}
