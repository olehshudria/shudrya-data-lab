-- sales_wh
CREATE OR ALTER VIEW dbo.v_monthly_sales AS

SELECT ddt.[Year] AS order_year,
       ddt.[Month] AS order_month,
       ddt.[MonthName] AS month_name,
       COALESCE(dcs.CountryRegion, 'Unknown') AS sales_region,
       COUNT(*) AS orders_cnt,
       SUM(fct.[Quantity]) AS units_sold,
       SUM(fct.[SalesTotal]) AS revenue
  FROM dbo.[FactSalesOrder] AS fct
  JOIN dbo.[DimDate] AS ddt
    ON ddt.[DateKey] = fct.[SalesOrderDateKey]
  LEFT JOIN dbo.[DimCustomer] AS dcs
    ON dcs.[CustomerKey] = fct.[CustomerKey]
 GROUP BY ddt.[Year], 
       ddt.[Month],
       ddt.[MonthName], 
       COALESCE(dcs.CountryRegion, 'Unknown')
       
GO

SELECT *
  FROM dbo.v_monthly_sales
 WHERE order_year = 2022
 ORDER BY order_month, sales_region
;