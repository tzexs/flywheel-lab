-- What happened after each search request that had at least one click or booking.
-- Bookings are attributed to the request through bookings.request_id.
with clicks as (
    select request_id, count(*) as n_clicks
    from {{ ref('stg_product__clicks') }}
    group by request_id
),

bookings as (
    select
        request_id,
        count(*)                as n_bookings,
        sum(gmv_eur)            as gmv_eur,
        sum(net_revenue_eur)    as net_revenue_eur
    from {{ ref('stg_product__bookings') }}
    where request_id is not null
    group by request_id
)

select
    coalesce(clicks.request_id, bookings.request_id)   as request_id,
    coalesce(clicks.n_clicks, 0)                        as n_clicks,
    coalesce(bookings.n_bookings, 0)                    as n_bookings,
    coalesce(bookings.gmv_eur, 0)                       as gmv_eur,
    coalesce(bookings.net_revenue_eur, 0)               as net_revenue_eur
from clicks
full outer join bookings
    on clicks.request_id = bookings.request_id
