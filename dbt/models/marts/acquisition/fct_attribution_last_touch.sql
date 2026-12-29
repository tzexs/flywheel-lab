-- One row per booking: the visitor's last paid touch (ad-click session) in the
-- `attribution_window_days` days before the booking, if any.
with bookings as (
    select booking_id, visitor_id, booked_at, booking_date, gmv_eur, net_revenue_eur
    from {{ ref('fct_bookings') }}
),

candidate_touches as (
    select
        bookings.booking_id,
        touches.touch_id,
        touches.touch_at,
        touches.platform,
        touches.campaign_id,
        row_number() over (
            partition by bookings.booking_id
            order by touches.touch_at desc, touches.touch_id desc
        ) as touch_rank
    from bookings
    inner join {{ ref('int_paid_touches') }} as touches
        on touches.visitor_id = bookings.visitor_id
        and touches.touch_at <= bookings.booked_at
        and touches.touch_at >= bookings.booked_at - interval {{ var('attribution_window_days') }} day
)

select
    bookings.booking_id,
    bookings.visitor_id,
    bookings.booked_at,
    bookings.booking_date,
    bookings.gmv_eur,
    bookings.net_revenue_eur,
    last_touch.touch_id,
    last_touch.touch_at,
    last_touch.platform                             as attributed_platform,
    last_touch.campaign_id                          as attributed_campaign_id,
    last_touch.touch_id is not null                 as is_attributed
from bookings
left join candidate_touches as last_touch
    on bookings.booking_id = last_touch.booking_id
    and last_touch.touch_rank = 1
