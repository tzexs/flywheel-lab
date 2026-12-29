select
    campaign_id,
    campaign_name,
    platform,
    objective,
    status
from {{ ref('stg_ads__campaigns') }}
