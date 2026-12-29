-- Clicks carry no visitor_id, so they are sampled through their request.
select
    clicks.request_id || ':' || cast(clicks.position as string)     as click_id,
    clicks.request_id,
    clicks.activity_id,
    clicks.position,
    clicks.ts                                       as clicked_at
from {{ source('product', 'clicks') }} as clicks
{% if sampling_active() %}
where clicks.request_id in (select request_id from {{ ref('stg_product__search_requests') }})
{% endif %}
