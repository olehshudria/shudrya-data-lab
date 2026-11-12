-- sales_wh
SELECT TOP 10
       fcs.[CustomerKey] AS customer_key,
       dcs.[FirstName] + ' ' + dcs.[LastName] AS customer_name,
	   dcs.[City] AS city,
	   dcs.[CountryRegion] AS country_region,
	   COUNT(*) AS orders_cnt,
	   MIN(ddt.[DateAltKey]) AS first_order_date,
	   MAX(ddt.[DateAltKey]) AS last_order_date,
	   SUM(fcs.[SalesTotal]) AS total_spent
  FROM [dbo].[FactSalesOrder] AS fcs
  JOIN [dbo].[DimCustomer] AS dcs
    ON dcs.[CustomerKey] = fcs.[CustomerKey]
  JOIN [dbo].[DimDate] AS ddt
    ON ddt.[DateKey] = fcs.[SalesOrderDateKey]
 GROUP BY fcs.[CustomerKey],
       dcs.[FirstName] + ' ' + dcs.[LastName],
	   dcs.[City],
	   dcs.[CountryRegion]
 ORDER BY total_spent DESC, customer_key
 ;