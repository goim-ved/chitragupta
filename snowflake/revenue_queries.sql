SELECT 
    transaction_date,
    store_id,
    SUM(total_amount) as daily_revenue
FROM stg_transactions
GROUP BY transaction_date, store_id
ORDER BY daily_revenue DESC;

SELECT 
    d.full_date,
    s.store_name,
    SUM(f.total_amount) as daily_revenue
FROM fact_transactions f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_store s ON f.store_id = s.store_id
GROUP BY d.full_date, s.store_name
ORDER BY daily_revenue DESC;

SELECT 
    d.year,
    p.category,
    SUM(f.total_amount) as category_revenue
FROM fact_transactions f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY d.year, p.category
ORDER BY category_revenue DESC;
