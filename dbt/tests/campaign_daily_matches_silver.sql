-- The day this run loads has the same totals in gold as in silver.
with gold as (
    select
        sum(impressions) as impressions,
        sum(clicks) as clicks,
        sum(cost) as cost,
        sum(conversions) as conversions
    from {{ ref('campaign_daily') }}
    where date = date '{{ var("ymd") }}'
),

silver as (
    select
        (
            select count(*) from {{ source('criteo', 'impressions') }}
            where event_ts::date = date '{{ var("ymd") }}'
        ) as impressions,
        (
            select count(*) from {{ source('criteo', 'clicks') }}
            where event_ts::date = date '{{ var("ymd") }}'
        ) as clicks,
        (
            select coalesce(sum(cost), 0)
            from {{ source('criteo', 'impressions') }}
            where event_ts::date = date '{{ var("ymd") }}'
        ) as cost,
        (
            select count(*) from {{ source('criteo', 'conversions') }}
            where conversion_ts::date = date '{{ var("ymd") }}'
        ) as conversions
)

select *
from gold
cross join silver
where
    gold.impressions is distinct from silver.impressions
    or gold.clicks is distinct from silver.clicks
    or gold.conversions is distinct from silver.conversions
    or gold.cost is null
    or abs(gold.cost - silver.cost) > 1e-6
