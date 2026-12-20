-- Every model shares out exactly the conversions that have a click.
with credited as (
    select
        model,
        sum(credited_conversions) as credits
    from {{ ref('attribution_comparison') }}
    where conversion_date = date '{{ var("ymd") }}'
    group by all
),

with_click as (
    select count(distinct conversion_key) as conversions
    from {{ source('criteo', 'user_journeys') }}
    where touch_type = 'click' and conversion_ts::date = date '{{ var("ymd") }}'
)

select *
from credited
cross join with_click
where abs(credited.credits - with_click.conversions) > 1e-6
