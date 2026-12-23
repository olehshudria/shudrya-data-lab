{{ config(
    materialized='incremental',
    unique_key='payment_id',
    incremental_strategy='merge'
) }}

select
    p.payment_id,
    p.sale_id,
    p.payment_date,
    c.car_key,
    r.showroom_key,
    p.customer_id,
    p.payment_kind,
    p.amount,
    p.loaded_at
from {{ ref('stg_payments') }} as p
left join {{ ref('dim_car') }} as c
    on  p.brand = c.brand
    and p.model = c.model
left join {{ ref('dim_showroom') }} as r
    on p.showroom = r.showroom

{% if is_incremental() %}
where p.loaded_at > (select max(loaded_at) from {{ this }})
{% endif %}