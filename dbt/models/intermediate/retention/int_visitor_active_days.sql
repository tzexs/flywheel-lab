-- One row per visitor and day with at least one session, with the day offset
-- since the visitor's first visit (0 = first day).
select distinct
    sessions.visitor_id,
    sessions.session_date                                               as active_date,
    {{ dbt.datediff('visitors.first_seen_date', 'sessions.session_date', 'day') }}   as days_since_first_seen
from {{ ref('stg_product__sessions') }} as sessions
inner join {{ ref('stg_product__visitors') }} as visitors
    on sessions.visitor_id = visitors.visitor_id
