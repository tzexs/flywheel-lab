-- One row per weekly acquisition cohort (week of first visit, Monday start).
-- "Returned within N days" = had a session on day 1..N after the first visit.
-- Only visitors observed for at least N full days are eligible for the DN rate,
-- so recent cohorts are not penalized for data that does not exist yet.
with data_end as (
    select max(active_date) as last_date from {{ ref('int_visitor_active_days') }}
),

visitor_returns as (
    select
        visitor_id,
        bool_or(days_since_first_seen between 1 and 7)  as returned_d7,
        bool_or(days_since_first_seen between 1 and 30) as returned_d30
    from {{ ref('int_visitor_active_days') }}
    group by visitor_id
),

visitors as (
    select
        dim.visitor_id,
        dim.cohort_week,
        {{ add_days('dim.first_seen_date', 7) }}  <= data_end.last_date      as is_d7_eligible,
        {{ add_days('dim.first_seen_date', 30) }} <= data_end.last_date      as is_d30_eligible,
        coalesce(visitor_returns.returned_d7, false)        as returned_d7,
        coalesce(visitor_returns.returned_d30, false)       as returned_d30
    from {{ ref('dim_visitors') }} as dim
    cross join data_end
    left join visitor_returns on dim.visitor_id = visitor_returns.visitor_id
)

select
    cohort_week,
    count(*)                                                        as cohort_size,
    count(*) filter (where is_d7_eligible)                          as d7_eligible_visitors,
    count(*) filter (where is_d7_eligible and returned_d7)          as d7_returned_visitors,
    round(
        count(*) filter (where is_d7_eligible and returned_d7)
        / nullif(count(*) filter (where is_d7_eligible), 0), 4
    )                                                               as d7_retention_rate,
    count(*) filter (where is_d30_eligible)                         as d30_eligible_visitors,
    count(*) filter (where is_d30_eligible and returned_d30)        as d30_returned_visitors,
    round(
        count(*) filter (where is_d30_eligible and returned_d30)
        / nullif(count(*) filter (where is_d30_eligible), 0), 4
    )                                                               as d30_retention_rate
from visitors
group by cohort_week
