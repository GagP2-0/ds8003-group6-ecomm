CREATE NAMESPACE IF NOT EXISTS local.ecomm;

-- DELIVERY PARSING CORRECTION: source CSV stores integral day counts as text like 3.0.
-- Parse them as DOUBLE for the CSV view, validate first, and then cast to INT
-- in the destination INSERT. Original four Iceberg schemas remain unchanged.

CREATE TEMPORARY VIEW sales_t (
    order_id STRING,
    order_date DATE,
    order_time STRING,
    order_status STRING,
    sales_channel STRING,
    customer_id STRING,
    customer_name STRING,
    customer_age INT,
    gender STRING,
    customer_segment STRING,
    customer_type STRING,
    customer_city STRING,
    customer_state STRING,
    customer_country STRING,
    region STRING,
    customer_postal_code STRING,
    payment_method STRING,
    payment_status STRING,
    currency STRING,
    shipping_method STRING,
    warehouse STRING,
    delivery_days DOUBLE,
    estimated_delivery_days DOUBLE,
    delivery_status STRING, 
    return_status STRING,
    return_reason STRING,
    customer_rating DECIMAL(10,2),
    review_sentiment STRING,
    customer_review STRING,
    marketing_channel STRING,
    campaign_name STRING,
    coupon_code STRING,
    loyalty_points_earned INT,
    loyalty_points_redeemed INT,
    quantity INT,
    gross_sales DECIMAL(10,2),
    discount_amount DECIMAL(10,2),
    tax_amount DECIMAL(10,2),
    shipping_cost DECIMAL(10,2),
    net_sales DECIMAL(10,2),
    product_cost DECIMAL(10,2),
    profit DECIMAL(10,2),
    profit_margin_percentage DECIMAL(10,2),
    customer_lifetime_value DECIMAL(10,2),
    is_repeat_customer STRING,
    customer_order_count INT
)USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/ecommerce_sales_customer_analytics_150k.csv', header 'true');

-- Fail before any source table is replaced if source delivery metrics change.
SELECT assert_true(
    COUNT(*) = 138116
    AND SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END) = 113559
    AND SUM(CASE WHEN order_status = 'Completed' AND delivery_days IS NOT NULL
                  AND estimated_delivery_days IS NOT NULL THEN 1 ELSE 0 END) = 113559
    AND SUM(CASE WHEN order_status = 'Completed'
                  AND delivery_days > estimated_delivery_days THEN 1 ELSE 0 END) = 16886
    AND SUM(CASE WHEN (delivery_days IS NOT NULL AND
                      (delivery_days <> CAST(delivery_days AS INT) OR delivery_days < 0
                       OR delivery_days > 2147483647))
                  OR (estimated_delivery_days IS NOT NULL AND
                      (estimated_delivery_days <> CAST(estimated_delivery_days AS INT)
                       OR estimated_delivery_days < 0 OR estimated_delivery_days > 2147483647))
                  THEN 1 ELSE 0 END) = 0,
    'Input CSV duration validation failed; do not load source tables'
) AS csv_delivery_preflight_check
FROM sales_t;

CREATE OR REPLACE TABLE local.ecomm.customer (
    customer_id STRING,
    customer_name STRING,
    customer_age INT,
    gender STRING,
    customer_segment STRING,
    customer_city STRING,
    customer_state STRING,
    customer_country STRING,
    region STRING,
    customer_postal_code STRING,
    customer_acquisition_cost DECIMAL(10,2)
) USING iceberg
PARTITIONED BY (customer_country);

CREATE TEMPORARY VIEW customer_t  (
    customer_id STRING,
    customer_name STRING,
    customer_age INT,
    gender STRING,
    customer_segment STRING,
    customer_city STRING,
    customer_state STRING,
    customer_country STRING,
    region STRING,
    customer_postal_code STRING,
    customer_acquisition_cost DECIMAL(10,2)
)
USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/customer_master.csv', header 'true');

select count(*) from customer_t;
--25000

insert into local.ecomm.customer
select * from customer_t;

select count(*) from local.ecomm.customer;
--25000

CREATE OR REPLACE TABLE local.ecomm.sales (
    order_id STRING,
    order_date DATE,
    order_time STRING,
    order_status STRING,
    sales_channel STRING,
    customer_id STRING,
    customer_name STRING,
    customer_age INT,
    gender STRING,
    customer_segment STRING,
    customer_type STRING,
    customer_city STRING,
    customer_state STRING,
    customer_country STRING,
    region STRING,
    customer_postal_code STRING,
    payment_method STRING,
    payment_status STRING,
    currency STRING,
    shipping_method STRING,
    warehouse STRING,
    delivery_days INT,
    estimated_delivery_days INT,
    delivery_status STRING, 
    return_status STRING,
    return_reason STRING,
    customer_rating DECIMAL(10,2),
    review_sentiment STRING,
    customer_review STRING,
    marketing_channel STRING,
    campaign_name STRING,
    coupon_code STRING,
    loyalty_points_earned INT,
    loyalty_points_redeemed INT,
    quantity INT,
    gross_sales DECIMAL(10,2),
    discount_amount DECIMAL(10,2),
    tax_amount DECIMAL(10,2),
    shipping_cost DECIMAL(10,2),
    net_sales DECIMAL(10,2),
    product_cost DECIMAL(10,2),
    profit DECIMAL(10,2),
    profit_margin_percentage DECIMAL(10,2),
    customer_lifetime_value DECIMAL(10,2),
    is_repeat_customer STRING,
    customer_order_count INT
    ) USING iceberg
    PARTITIONED BY (months(order_date));


select count(*) from sales_t;
--138116

insert into local.ecomm.sales
select
    order_id,
    order_date,
    order_time,
    order_status,
    sales_channel,
    customer_id,
    customer_name,
    customer_age,
    gender,
    customer_segment,
    customer_type,
    customer_city,
    customer_state,
    customer_country,
    region,
    customer_postal_code,
    payment_method,
    payment_status,
    currency,
    shipping_method,
    warehouse,
    CAST(delivery_days AS INT) AS delivery_days,
    CAST(estimated_delivery_days AS INT) AS estimated_delivery_days,
    delivery_status,
    return_status,
    return_reason,
    customer_rating,
    review_sentiment,
    customer_review,
    marketing_channel,
    campaign_name,
    coupon_code,
    loyalty_points_earned,
    loyalty_points_redeemed,
    quantity,
    gross_sales,
    discount_amount,
    tax_amount,
    shipping_cost,
    net_sales,
    product_cost,
    profit,
    profit_margin_percentage,
    customer_lifetime_value,
    is_repeat_customer,
    customer_order_count
from sales_t;

select count(*) from local.ecomm.sales;

-- Post-load assertion: a matching row count alone does not prove valid values.
SELECT assert_true(
    COUNT(*) = 138116
    AND SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END) = 113559
    AND SUM(CASE WHEN order_status = 'Completed' AND delivery_days IS NOT NULL
                  AND estimated_delivery_days IS NOT NULL THEN 1 ELSE 0 END) = 113559
    AND SUM(CASE WHEN order_status = 'Completed'
                  AND delivery_days > estimated_delivery_days THEN 1 ELSE 0 END) = 16886,
    'Loaded source sales delivery validation failed'
) AS source_delivery_postload_check
FROM local.ecomm.sales;

--138116


CREATE OR REPLACE TABLE local.ecomm.orders (
    order_id STRING,
    product_id STRING,
    quantity INT,
    unit_price DECIMAL(10,2),
    discount_percentage DECIMAL(10,2),
    discount_amount DECIMAL(10,2),
    gross_sales DECIMAL(10,2),
    tax_amount DECIMAL(10,2),
    shipping_cost DECIMAL(10,2),
    net_sales DECIMAL(10,2),
    product_cost DECIMAL(10,2),
    profit DECIMAL(10,2)
) USING iceberg
PARTITIONED BY (product_id);


CREATE TEMPORARY VIEW orders_t (
    order_id STRING,
    product_id STRING,
    quantity INT,
    unit_price DECIMAL(10,2),
    discount_percentage DECIMAL(10,2),
    discount_amount DECIMAL(10,2),
    gross_sales DECIMAL(10,2),
    tax_amount DECIMAL(10,2),
    shipping_cost DECIMAL(10,2),
    net_sales DECIMAL(10,2),
    product_cost DECIMAL(10,2),
    profit DECIMAL(10,2)
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/order_items.csv', header 'true');

select count(*) from orders_t;
--397569

insert into local.ecomm.orders 
select * from orders_t;

select count(*) from local.ecomm.orders;
--397569

CREATE OR REPLACE TABLE local.ecomm.products (
    product_id STRING,
    product_name STRING,
    product_category STRING,
    product_subcategory STRING,
    brand STRING,
    supplier STRING,
    unit_price DECIMAL(10,2),
    product_cost DECIMAL(10,2),
    product_rating DECIMAL(10,2)
) USING iceberg
PARTITIONED BY (product_category);



CREATE TEMPORARY VIEW products_t (
   product_id STRING,
    product_name STRING,
    product_category STRING,
    product_subcategory STRING,
    brand STRING,
    supplier STRING,
    unit_price DECIMAL(10,2),
    product_cost DECIMAL(10,2),
    product_rating DECIMAL(10,2)
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/product_catalog.csv', header 'true');

select count(*) from products_t;
--1175

insert into local.ecomm.products
select * from products_t;

select count(*) from local.ecomm.products;
--1175