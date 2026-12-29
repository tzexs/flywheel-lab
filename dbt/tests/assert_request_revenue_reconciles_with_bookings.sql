-- Revenue attributed to search requests must equal the net revenue of search
-- bookings: nothing lost or double counted in the request-level join.
with from_requests as (
    select coalesce(sum(revenue_eur), 0) as revenue_eur from {{ ref('fct_ranking_requests') }}
),

from_bookings as (
    select coalesce(sum(net_revenue_eur), 0) as revenue_eur
    from {{ ref('fct_bookings') }}
    where is_search_booking
)

select from_requests.revenue_eur as request_revenue, from_bookings.revenue_eur as booking_revenue
from from_requests cross join from_bookings
where abs(from_requests.revenue_eur - from_bookings.revenue_eur) > 0.01
