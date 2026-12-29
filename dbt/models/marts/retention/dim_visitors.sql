-- One row per visitor: acquisition attributes plus lifetime activity in the window.
with sessions as (
    select visitor_id, count(*) as n_sessions, max(started_at) as last_seen_at
    from {{ ref('stg_product__sessions') }}
    group by visitor_id
),

bookings as (
    select
        visitor_id,
        count(*)                as n_bookings,
        min(booked_at)          as first_booking_at,
        sum(gmv_eur)            as total_gmv_eur,
        sum(net_revenue_eur)    as total_net_revenue_eur
    from {{ ref('fct_bookings') }}
    group by visitor_id
)

select
    visitors.visitor_id,
    visitors.first_seen_at,
    visitors.first_seen_date,
    cast(date_trunc('week', visitors.first_seen_date) as date)     as cohort_week,
    visitors.country,
    visitors.device,
    visitors.acquisition_channel,
    visitors.acquisition_campaign_id,
    sessions.last_seen_at,
    coalesce(sessions.n_sessions, 0)                                as n_sessions,
    coalesce(bookings.n_bookings, 0)                                as n_bookings,
    coalesce(bookings.n_bookings, 0) > 0                            as is_booker,
    bookings.first_booking_at,
    coalesce(bookings.total_gmv_eur, 0)                             as total_gmv_eur,
    coalesce(bookings.total_net_revenue_eur, 0)                     as total_net_revenue_eur
from {{ ref('stg_product__visitors') }} as visitors
left join sessions on visitors.visitor_id = sessions.visitor_id
left join bookings on visitors.visitor_id = bookings.visitor_id
