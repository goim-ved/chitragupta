CREATE OR REPLACE TABLE stg_transactions (
    transaction_id VARCHAR,
    customer_id INT,
    product_id INT,
    store_id INT,
    transaction_date DATE,
    transaction_time TIME,
    quantity INT,
    unit_price DOUBLE,
    total_amount DOUBLE,
    payment_method VARCHAR
);

CREATE OR REPLACE TABLE dim_product (
    product_id INT PRIMARY KEY,
    product_name VARCHAR,
    category VARCHAR
);

CREATE OR REPLACE TABLE dim_customer (
    customer_id INT PRIMARY KEY,
    customer_name VARCHAR,
    segment VARCHAR,
    email VARCHAR
);

CREATE OR REPLACE TABLE dim_store (
    store_id INT PRIMARY KEY,
    store_name VARCHAR,
    city VARCHAR,
    state VARCHAR
);

CREATE OR REPLACE TABLE dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE,
    day INT,
    month INT,
    year INT,
    quarter INT,
    day_of_week VARCHAR
);

CREATE OR REPLACE TABLE fact_transactions (
    transaction_id VARCHAR PRIMARY KEY,
    customer_id INT REFERENCES dim_customer(customer_id),
    product_id INT REFERENCES dim_product(product_id),
    store_id INT REFERENCES dim_store(store_id),
    date_key INT REFERENCES dim_date(date_key),
    transaction_time TIME,
    quantity INT,
    unit_price DOUBLE,
    total_amount DOUBLE,
    payment_method VARCHAR
);
