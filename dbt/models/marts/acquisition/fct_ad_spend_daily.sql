{{
    config(
        materialized='incremental',
        incremental_strategy=day_replace_strategy(),
        unique_key=['spend_date', 'campaign_id'],
    )
}}
-- One row per (spend_date, campaign_id), spend in EUR.
-- Spend for campaigns missing from dim_campaigns is kept (money was spent) and
-- flagged; the relationships test on campaign_id reports it (P3).
select
    spend.spend_date,
    spend.campaign_id,
    spend.platform,
    coalesce(campaigns.campaign_name, spend.campaign_name)  as campaign_name,
    campaigns.objective,
    campaigns.campaign_id is not null                       as is_known_campaign,
    spend.impressions,
    spend.clicks,
    spend.spend_eur
from {{ ref('int_ad_spend_unioned') }} as spend
left join {{ ref('dim_campaigns') }} as campaigns
    on spend.campaign_id = campaigns.campaign_id
where {{ incremental_window('spend.spend_date') }}
