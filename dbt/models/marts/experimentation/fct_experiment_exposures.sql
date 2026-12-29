{{ config(materialized=spark_mart_materialization(), location=marts_location('fct_experiment_exposures')) }}
-- One row per (experiment, visitor): the variant and the first exposure.
-- A visitor is exposed when they make a search request during the experiment.
select
    experiment_id || ':' || visitor_id      as exposure_id,
    experiment_id,
    visitor_id,
    variant,
    min(request_ts)                         as first_exposure_at,
    cast(min(request_ts) as date)           as first_exposure_date,
    count(*)                                as n_requests
from {{ ref('int_experiment_requests') }}
group by experiment_id, visitor_id, variant
