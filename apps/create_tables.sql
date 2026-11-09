CREATE NAMESPACE IF NOT EXISTS lakehouse.ecomm;
 
CREATE OR REPLACE TABLE lakehouse.ecomm.customer (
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
    customer_acquisition_cost DOUBLE
) USING iceberg
PARTITIONED BY (customer_country);



CREATE OR REPLACE TEMPORARY VIEW customer_t (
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
    customer_acquisition_cost DOUBLE
)
USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/customer_master.csv', header 'true');

SELECT count(*) FROM customer_t;
--25000

INSERT INTO lakehouse.ecomm.customer
SELECT * FROM customer_t;

SELECT count(*) FROM lakehouse.ecomm.customer;
--25000

CREATE OR REPLACE TABLE lakehouse.ecomm.sales (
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
    customer_rating DOUBLE,
    review_sentiment STRING,
    customer_review STRING,
    marketing_channel STRING,
    campaign_name STRING,
    coupon_code STRING,
    loyalty_points_earned INT,
    loyalty_points_redeemed INT,
    quantity INT,
    gross_sales DOUBLE,
    discount_amount DOUBLE,
    tax_amount DOUBLE,
    shipping_cost DOUBLE,
    net_sales DOUBLE,
    product_cost DOUBLE,
    profit DOUBLE,
    profit_margin_percentage DOUBLE,
    customer_lifetime_value DOUBLE,
    is_repeat_customer STRING,
    customer_order_count INT
) USING iceberg
PARTITIONED BY (months(order_date));

CREATE OR REPLACE TEMPORARY VIEW sales_t (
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
    customer_rating DOUBLE,
    review_sentiment STRING,
    customer_review STRING,
    marketing_channel STRING,
    campaign_name STRING,
    coupon_code STRING,
    loyalty_points_earned INT,
    loyalty_points_redeemed INT,
    quantity INT,
    gross_sales DOUBLE,
    discount_amount DOUBLE,
    tax_amount DOUBLE,
    shipping_cost DOUBLE,
    net_sales DOUBLE,
    product_cost DOUBLE,
    profit DOUBLE,
    profit_margin_percentage DOUBLE,
    customer_lifetime_value DOUBLE,
    is_repeat_customer STRING,
    customer_order_count INT
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/ecommerce_sales_customer_analytics_150k.csv', header 'true');

SELECT count(*) FROM sales_t;
--138116

INSERT INTO lakehouse.ecomm.sales
SELECT * FROM sales_t;

SELECT count(*) FROM lakehouse.ecomm.sales;
--138116

CREATE OR REPLACE TABLE lakehouse.ecomm.orders (
    order_id STRING,
    product_id STRING,
    quantity INT,
    unit_price DOUBLE,
    discount_percentage DOUBLE,
    discount_amount DOUBLE,
    gross_sales DOUBLE,
    tax_amount DOUBLE,
    shipping_cost DOUBLE,
    net_sales DOUBLE,
    product_cost DOUBLE,
    profit DOUBLE
) USING iceberg
PARTITIONED BY (bucket(8, product_id));

CREATE OR REPLACE TEMPORARY VIEW orders_t (
    order_id STRING,
    product_id STRING,
    quantity INT,
    unit_price DOUBLE,
    discount_percentage DOUBLE,
    discount_amount DOUBLE,
    gross_sales DOUBLE,
    tax_amount DOUBLE,
    shipping_cost DOUBLE,
    net_sales DOUBLE,
    product_cost DOUBLE,
    profit DOUBLE
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/order_items.csv', header 'true');

SELECT count(*) FROM orders_t;
--397569

INSERT INTO lakehouse.ecomm.orders
SELECT * FROM orders_t;

SELECT count(*) FROM lakehouse.ecomm.orders;
--397569

CREATE OR REPLACE TABLE lakehouse.ecomm.products (
    product_id STRING,
    product_name STRING,
    product_category STRING,
    product_subcategory STRING,
    brand STRING,
    supplier STRING,
    unit_price DOUBLE,
    product_cost DOUBLE,
    product_rating DOUBLE
) USING iceberg
PARTITIONED BY (product_category);

CREATE OR REPLACE TEMPORARY VIEW products_t (
    product_id STRING,
    product_name STRING,
    product_category STRING,
    product_subcategory STRING,
    brand STRING,
    supplier STRING,
    unit_price DOUBLE,
    product_cost DOUBLE,
    product_rating DOUBLE
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/product_catalog.csv', header 'true');

SELECT count(*) FROM products_t;
--1175

INSERT INTO lakehouse.ecomm.products
SELECT * FROM products_t;

SELECT count(*) FROM lakehouse.ecomm.products;
--1175
