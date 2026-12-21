-- Завдання 2.2
-- view
-- Завдання 3.2
-- 11
-- Завдання 4
select brand,
       sum(revenue) as total_revenue
  from analytics.brand_monthly_revenue
 group by brand
 order by total_revenue desc;
-- Škoda
-- Завдання 5
-- Моделі, які читають stg_payments напряму: dim_car, dim_showroom
-- Чи залежить fct_sales від stg_payments через інші моделі: так (через dim_car і dim_showroom)
