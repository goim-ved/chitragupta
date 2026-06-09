MERGE INTO dim_product target
USING (SELECT DISTINCT product_id FROM stg_transactions) source
ON target.product_id = source.product_id
WHEN NOT MATCHED THEN
INSERT (product_id, product_name, category)
VALUES (
    source.product_id,
    CONCAT('Product_', source.product_id),
    CASE WHEN MOD(source.product_id, 3) = 0 THEN 'Electronics'
         WHEN MOD(source.product_id, 3) = 1 THEN 'Apparel'
         ELSE 'Home & Kitchen' END
);

MERGE INTO dim_customer target
USING (SELECT DISTINCT customer_id FROM stg_transactions) source
ON target.customer_id = source.customer_id
WHEN NOT MATCHED THEN
INSERT (customer_id, customer_name, segment, email)
VALUES (
    source.customer_id,
    CONCAT('Customer_', source.customer_id),
    CASE WHEN MOD(source.customer_id, 2) = 0 THEN 'Consumer' ELSE 'Corporate' END,
    CONCAT('customer_', source.customer_id, '@example.com')
);

MERGE INTO dim_store target
USING (SELECT DISTINCT store_id FROM stg_transactions) source
ON target.store_id = source.store_id
WHEN NOT MATCHED THEN
INSERT (store_id, store_name, city, state)
VALUES (
    source.store_id,
    CONCAT('Store_', source.store_id),
    CASE WHEN MOD(source.store_id, 3) = 0 THEN 'New York'
         WHEN MOD(source.store_id, 3) = 1 THEN 'Los Angeles'
         ELSE 'Chicago' END,
    CASE WHEN MOD(source.store_id, 3) = 0 THEN 'NY'
         WHEN MOD(source.store_id, 3) = 1 THEN 'CA'
         ELSE 'IL' END
);

MERGE INTO dim_date target
USING (
    SELECT DISTINCT 
        transaction_date,
        YEAR(transaction_date) * 10000 + MONTH(transaction_date) * 100 + DAY(transaction_date) as date_key
    FROM stg_transactions
) source
ON target.date_key = source.date_key
WHEN NOT MATCHED THEN
INSERT (date_key, full_date, day, month, year, quarter, day_of_week)
VALUES (
    source.date_key,
    source.transaction_date,
    DAY(source.transaction_date),
    MONTH(source.transaction_date),
    YEAR(source.transaction_date),
    QUARTER(source.transaction_date),
    DAYNAME(source.transaction_date)
);

INSERT INTO fact_transactions (
    transaction_id, customer_id, product_id, store_id, date_key, 
    transaction_time, quantity, unit_price, total_amount, payment_method
)
SELECT 
    stg.transaction_id,
    stg.customer_id,
    stg.product_id,
    stg.store_id,
    YEAR(stg.transaction_date) * 10000 + MONTH(stg.transaction_date) * 100 + DAY(stg.transaction_date) as date_key,
    stg.transaction_time,
    stg.quantity,
    stg.unit_price,
    stg.total_amount,
    stg.payment_method
FROM stg_transactions stg
LEFT JOIN fact_transactions fact ON stg.transaction_id = fact.transaction_id
WHERE fact.transaction_id IS NULL;

TRUNCATE TABLE stg_transactions;
