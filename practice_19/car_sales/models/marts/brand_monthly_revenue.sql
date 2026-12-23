select
    c.brand,
    cast(date_trunc('month', s.sale_date) as date) as sales_month,
    count(*)                                       as cars_sold,
    sum(s.sale_price)                              as revenue
from {{ ref('fct_sales') }} as s
join {{ ref('dim_car') }}   as c
    on s.car_key = c.car_key
where s.sale_date >= '{{ var('report_start_date') }}'
group by c.brand, cast(date_trunc('month', s.sale_date) as date)