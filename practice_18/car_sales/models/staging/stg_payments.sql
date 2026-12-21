select
    CAST(payment_id AS INT) as payment_id,
    CAST(sale_id AS INT) as sale_id,
    CAST(payment_date AS DATE) as payment_date,
    payment_kind,
    showroom,
    brand,
    model,
    CAST(customer_id AS INT) as customer_id,
    CAST(amount AS INT) as amount,
    loaded_at
from {{ source('raw', 'payments') }}