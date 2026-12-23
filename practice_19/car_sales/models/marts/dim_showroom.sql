with all_showrooms as (
    select showroom
      from {{ ref('stg_sales') }}
    union
    select showroom
      from {{ ref('stg_payments') }}
)

select
    row_number() over (order by ds.showroom) as showroom_key,
    ds.showroom,
    s.region as region
from all_showrooms as ds
left join {{ ref('showrooms') }} as s
  on ds.showroom = s.showroom