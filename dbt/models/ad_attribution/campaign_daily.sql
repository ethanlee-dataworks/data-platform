-- A conversion credits clicks up to 30 days old, so each run recalculates the last 30 days too.
{{ config(unique_key='date') }}

with impressions as (
    select
        campaign_id,
        event_ts::date as date,
        count(*) as impressions,
        sum(cost) as cost
    from {{ source('criteo', 'impressions') }}
    where {{ run_days('event_ts::date', lookback=30) }}
    group by all
),

clicks as (
    select
        campaign_id,
        event_ts::date as date,
        count(*) as clicks
    from {{ source('criteo', 'clicks') }}
    where {{ run_days('event_ts::date', lookback=30) }}
    group by all
),

conversions as (
    select
        campaign_id,
        conversion_ts::date as date,
        count(*) as conversions,
        count(*) filter (where criteo_attributed) as criteo_label_conversions
    from {{ source('criteo', 'conversions') }}
    where {{ run_days('conversion_ts::date', lookback=30) }}
    group by all
),

-- Credits go to the day of the click, the same day its cost is counted.
credits as (
    select
        campaign_id,
        touch_date as date,
        sum(credit) filter (where model = 'last_click') as attributed_conv_last_click,
        sum(credit) filter (where model = 'first_click') as attributed_conv_first_click,
        sum(credit) filter (where model = 'linear') as attributed_conv_linear,
        sum(credit) filter (where model = 'time_decay_7d') as attributed_conv_time_decay
    from {{ source('criteo', 'attribution') }}
    where {{ run_days('touch_date', lookback=30) }}
    group by all
),

joined as (
    select
        campaign_id,
        date,
        coalesce(impressions, 0) as impressions,
        coalesce(clicks, 0) as clicks,
        coalesce(cost, 0) as cost,
        coalesce(conversions, 0) as conversions,
        coalesce(criteo_label_conversions, 0) as criteo_label_conversions,
        coalesce(attributed_conv_last_click, 0) as attributed_conv_last_click,
        coalesce(attributed_conv_first_click, 0) as attributed_conv_first_click,
        coalesce(attributed_conv_linear, 0) as attributed_conv_linear,
        coalesce(attributed_conv_time_decay, 0) as attributed_conv_time_decay
    from impressions
    full join clicks using (campaign_id, date)
    full join conversions using (campaign_id, date)
    full join credits using (campaign_id, date)
),

loaded as (
    select max(conversion_ts)::date as last_date from {{ source('criteo', 'conversions') }}
)

select
    joined.campaign_id,
    joined.date,
    joined.impressions,
    joined.clicks,
    joined.cost,
    joined.clicks / nullif(joined.impressions, 0) as ctr,
    joined.conversions,
    joined.criteo_label_conversions,
    joined.attributed_conv_last_click,
    joined.attributed_conv_first_click,
    joined.attributed_conv_linear,
    joined.attributed_conv_time_decay,
    joined.attributed_conv_last_click / nullif(joined.clicks, 0) as cvr,
    joined.cost / nullif(joined.attributed_conv_last_click, 0) as cpa_last_click,
    joined.cost / nullif(joined.attributed_conv_first_click, 0) as cpa_first_click,
    joined.cost / nullif(joined.attributed_conv_linear, 0) as cpa_linear,
    joined.cost / nullif(joined.attributed_conv_time_decay, 0) as cpa_time_decay,
    joined.cost / nullif(joined.criteo_label_conversions, 0) as cpa_criteo_label,
    joined.date <= loaded.last_date - 30 as is_final
from joined
cross join loaded
