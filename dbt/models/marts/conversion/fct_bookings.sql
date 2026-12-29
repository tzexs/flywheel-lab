{{
    config(
        materialized='incremental',
        incremental_strategy=day_replace_strategy(),
        unique_key='booking_id',
    )
}}
-- One row per booking, amounts in EUR (P5 normalized in staging).
select
    bookings.booking_id,
    bookings.visitor_id,
    bookings.request_id,
    bookings.request_id is not null     as is_search_booking,
    bookings.activity_id,
    activities.destination,
    activities.category,
    bookings.booked_at,
    bookings.booking_date,
    bookings.gmv_eur,
    bookings.net_revenue_eur,
    bookings.original_currency,
    bookings.fx_rate_to_eur
from {{ ref('stg_product__bookings') }} as bookings
left join {{ ref('stg_product__activities') }} as activities
    on bookings.activity_id = activities.activity_id
where {{ incremental_window('bookings.booking_date') }}
