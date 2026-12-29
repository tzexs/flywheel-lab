-- Currency normalization (P5). Upstream sends amounts in the booking currency
-- even though the columns are called *_eur. We keep the original amounts and
-- convert to EUR with the daily rate from the fx_rates seed.
with bookings as (
    select * from {{ sampled_source('product', 'bookings') }}
),

fx as (
    select rate_date, from_currency, rate
    from {{ ref('fx_rates') }}
    where to_currency = 'EUR'
)

select
    bookings.booking_id,
    bookings.visitor_id,
    bookings.request_id,
    bookings.activity_id,
    bookings.ts                                     as booked_at,
    cast(bookings.ts as date)                       as booking_date,
    bookings.currency                               as original_currency,
    bookings.gmv_eur                                as gmv_original,
    bookings.net_revenue_eur                        as net_revenue_original,
    fx.rate                                         as fx_rate_to_eur,
    round(bookings.gmv_eur * fx.rate, 2)            as gmv_eur,
    round(bookings.net_revenue_eur * fx.rate, 2)    as net_revenue_eur
from bookings
left join fx
    on fx.rate_date = cast(bookings.ts as date)
    and fx.from_currency = bookings.currency
