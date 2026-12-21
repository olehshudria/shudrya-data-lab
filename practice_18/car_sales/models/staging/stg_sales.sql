select
    CAST(sale_id AS INT) as sale_id,
    CAST(sale_date AS DATE) as sale_date,
    CAST(delivery_date AS DATE) as delivery_date,
    brand,
    model,
    showroom,
    payment_type,
    CAST(customer_id AS INT) as customer_id,
    CAST(sale_price AS INT) as sale_price,
    CAST(discount AS INT) as discount
from {{ source('raw', 'sales') }}