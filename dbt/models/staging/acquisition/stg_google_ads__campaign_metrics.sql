-- One row per (date, campaign). Money stays in micros of the account currency here;
-- conversion to EUR happens once, in int_ad_spend_unioned.
select
    segments_date               as spend_date,
    campaign_id,
    campaign_name,
    metrics_impressions         as impressions,
    metrics_clicks              as clicks,
    metrics_cost_micros         as spend_micros,
    customer_currency_code      as currency
from {{ source('google_ads', 'campaign_metrics') }}
