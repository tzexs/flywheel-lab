-- One row per (date, campaign). Meta reports spend in currency units (decimal);
-- we convert to micros so both platforms share one unit.
select
    date_start                              as spend_date,
    campaign_id,
    campaign_name,
    impressions,
    clicks,
    cast(round(spend * 1000000) as bigint)  as spend_micros,
    account_currency                        as currency
from {{ source('meta_ads', 'insights') }}
