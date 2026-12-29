{{ config(materialized=spark_mart_materialization(), location=marts_location('fct_experiment_visitor_outcomes')) }}
-- One row per exposed visitor: outcomes from their first exposure until the
-- experiment's last day. Visitor-level revenue_eur (net) is the metric for M4.
with experiment_end as (
    select experiment_id, max(request_date) as last_date
    from {{ ref('int_experiment_requests') }}
    group by experiment_id
),

exposures as (
    select exposures.*, experiment_end.last_date as experiment_last_date
    from {{ ref('fct_experiment_exposures') }} as exposures
    inner join experiment_end on exposures.experiment_id = experiment_end.experiment_id
),

bookings as (
    select
        exposures.exposure_id,
        count(*)                            as n_bookings,
        sum(bookings.net_revenue_eur)       as revenue_eur,
        sum(bookings.gmv_eur)               as gmv_eur
    from exposures
    inner join {{ ref('fct_bookings') }} as bookings
        on bookings.visitor_id = exposures.visitor_id
        and bookings.booked_at >= exposures.first_exposure_at
        and bookings.booking_date <= exposures.experiment_last_date
    group by exposures.exposure_id
)

select
    exposures.exposure_id,
    exposures.experiment_id,
    exposures.visitor_id,
    exposures.variant,
    exposures.first_exposure_at,
    exposures.n_requests,
    coalesce(bookings.n_bookings, 0)            as n_bookings,
    coalesce(bookings.n_bookings, 0) > 0        as booked,
    coalesce(bookings.gmv_eur, 0)               as gmv_eur,
    coalesce(bookings.revenue_eur, 0)           as revenue_eur
from exposures
left join bookings on exposures.exposure_id = bookings.exposure_id
