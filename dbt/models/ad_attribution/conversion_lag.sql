{{ config(unique_key='conversion_date') }}

with lags as (
    select
        conversion_key,
        campaign_id,
        conversion_ts::date as conversion_date,
        criteo_attributed,
        min(lag_s) filter (where touch_type = 'click') as last_click,
        max(lag_s) filter (where touch_type = 'click') as first_click,
        max(lag_s) as first_touch
    from {{ source('criteo', 'user_journeys') }}
    where {{ run_days('conversion_ts::date') }}
    group by all
)

select
    conversion_date,
    campaign_id,
    lag_basis,
    (lag_s // 86400)::int as lag_days,
    count(*) as conversions,
    count(*) filter (where criteo_attributed) as criteo_label_conversions
from lags
unpivot (lag_s for lag_basis in (last_click, first_click, first_touch))
group by all
