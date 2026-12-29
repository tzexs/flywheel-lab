-- A paid touch = a session that started from a paid ad click (channel google_ads
-- or meta_ads with a campaign). Input for last-touch attribution.
select
    session_id          as touch_id,
    visitor_id,
    started_at          as touch_at,
    channel             as platform,
    campaign_id
from {{ ref('stg_product__sessions') }}
where channel in ('google_ads', 'meta_ads')
    and campaign_id is not null
