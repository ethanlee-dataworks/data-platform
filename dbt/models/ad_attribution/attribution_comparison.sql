{{ config(unique_key='conversion_date') }}

with conversions as (
    select
        campaign_id,
        conversion_ts::date as conversion_date,
        count(*) as conversions,
        count(*) filter (where criteo_attributed) as criteo_label_conversions
    from {{ source('criteo', 'conversions') }}
    where {{ run_days('conversion_ts::date') }}
    group by all
),

credits as (
    select
        campaign_id,
        conversion_ts::date as conversion_date,
        model,
        sum(credit) as credited_conversions,
        sum(credit) filter (where lag_s // 86400 = 0) as credit_lag_0d,
        sum(credit) filter (where lag_s // 86400 between 1 and 7) as credit_lag_1_7d,
        sum(credit) filter (where lag_s // 86400 between 8 and 14) as credit_lag_8_14d,
        sum(credit) filter (where lag_s // 86400 between 15 and 30) as credit_lag_15_30d,
        sum(credit * lag_s / 86400) / sum(credit) as credit_weighted_lag_days
    from {{ source('criteo', 'attribution') }}
    where {{ run_days('conversion_ts::date') }}
    group by all
)

select
    conversion_date,
    campaign_id,
    credits.model,
    conversions.conversions,
    credits.credited_conversions,
    conversions.criteo_label_conversions,
    credits.credited_conversions - conversions.criteo_label_conversions as overclaim_conversions,
    coalesce(credits.credit_lag_0d, 0) as credit_lag_0d,
    coalesce(credits.credit_lag_1_7d, 0) as credit_lag_1_7d,
    coalesce(credits.credit_lag_8_14d, 0) as credit_lag_8_14d,
    coalesce(credits.credit_lag_15_30d, 0) as credit_lag_15_30d,
    credits.credit_weighted_lag_days
from credits
inner join conversions using (campaign_id, conversion_date)
