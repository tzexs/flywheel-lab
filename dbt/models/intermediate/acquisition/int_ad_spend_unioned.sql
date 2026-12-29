-- Google + Meta spend in one shape, converted to EUR with the daily fx rate.
-- Columns are listed explicitly (not `union all by name`) so both engines accept it.
{% set spend_columns = 'spend_date, campaign_id, campaign_name, impressions, clicks, spend_micros, currency' %}
with spend as (
    select 'google_ads' as platform, {{ spend_columns }} from {{ ref('stg_google_ads__campaign_metrics') }}
    union all
    select 'meta_ads' as platform, {{ spend_columns }} from {{ ref('stg_meta_ads__insights') }}
),

fx as (
    select rate_date, from_currency, rate
    from {{ ref('fx_rates') }}
    where to_currency = 'EUR'
)

select
    spend.spend_date,
    spend.campaign_id,
    spend.platform,
    spend.campaign_name,
    spend.impressions,
    spend.clicks,
    spend.spend_micros,
    spend.currency                                          as original_currency,
    round(spend.spend_micros / 1000000.0 * fx.rate, 2)      as spend_eur
from spend
left join fx
    on fx.rate_date = spend.spend_date
    and fx.from_currency = spend.currency
