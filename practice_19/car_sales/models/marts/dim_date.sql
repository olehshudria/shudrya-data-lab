with days as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2026-01-01' as date)",
        end_date="cast('2027-01-01' as date)"
    ) }}
)
select
    cast(date_day as date) as date_day,
    cast(extract(year from date_day) as int) as year,
    cast(extract(month from date_day) as int) as month,
    cast(extract(isodow from date_day) as int) as day_of_week,
    case when extract(isodow from date_day) <= 5 then false else true end as is_weekend
from days