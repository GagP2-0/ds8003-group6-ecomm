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
    customer_acquisition_cost FLOAT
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
    customer_acquisition_cost FLOAT
)
USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/customer_master.csv', header 'true');

select count(*) from customer_t;
--25000

insert into lakehouse.ecomm.customer
select * from customer_t;

select count(*) from lakehouse.ecomm.customer;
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
    customer_rating FLOAT,
    review_sentiment STRING,
    customer_review STRING,
    marketing_channel STRING,
    campaign_name STRING,
    coupon_code STRING,
    loyalty_points_earned INT,
    loyalty_points_redeemed INT,
    quantity INT,
    gross_sales FLOAT,
    discount_amount FLOAT,
    tax_amount FLOAT,
    shipping_cost FLOAT,
    net_sales FLOAT,
    product_cost FLOAT,
    profit FLOAT,
    profit_margin_percentage FLOAT,
    customer_lifetime_value FLOAT,
    is_repeat_customer STRING,
    customer_order_count INT
    ) USING iceberg
    PARTITIONED BY (days(order_date));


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
    delivery_days INT,
    estimated_delivery_days INT,
    delivery_status STRING, 
    return_status STRING,
    return_reason STRING,
    customer_rating FLOAT,
    review_sentiment STRING,
    customer_review STRING,
    marketing_channel STRING,
    campaign_name STRING,
    coupon_code STRING,
    loyalty_points_earned INT,
    loyalty_points_redeemed INT,
    quantity INT,
    gross_sales FLOAT,
    discount_amount FLOAT,
    tax_amount FLOAT,
    shipping_cost FLOAT,
    net_sales FLOAT,
    product_cost FLOAT,
    profit FLOAT,
    profit_margin_percentage FLOAT,
    customer_lifetime_value FLOAT,
    is_repeat_customer STRING,
    customer_order_count INT
)USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/ecommerce_sales_customer_analytics_150k.csv', header 'true');

select count(*) from sales_t;
--138116

insert into lakehouse.ecomm.sales
select * from sales_t;

select count(*) from lakehouse.ecomm.sales;
--138116


CREATE OR REPLACE TABLE lakehouse.ecomm.orders (
    order_id STRING,
    product_id STRING,
    quantity INT,
    unit_price FLOAT,
    discount_percentage FLOAT,
    discount_amount FLOAT,
    gross_sales FLOAT,
    tax_amount FLOAT,
    shipping_cost FLOAT,
    net_sales FLOAT,
    product_cost FLOAT,
    profit FLOAT
) USING iceberg
PARTITIONED BY (product_id);


CREATE TEMPORARY VIEW orders_t (
    order_id STRING,
    product_id STRING,
    quantity INT,
    unit_price FLOAT,
    discount_percentage FLOAT,
    discount_amount FLOAT,
    gross_sales FLOAT,
    tax_amount FLOAT,
    shipping_cost FLOAT,
    net_sales FLOAT,
    product_cost FLOAT,
    profit FLOAT
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/order_items.csv', header 'true');

select count(*) from orders_t;
--397569

insert into lakehouse.ecomm.orders 
select * from orders_t;

select count(*) from lakehouse.ecomm.orders;
--397569

CREATE OR REPLACE TABLE lakehouse.ecomm.products (
    product_id STRING,
    product_name STRING,
    product_category STRING,
    product_subcategory STRING,
    brand STRING,
    supplier STRING,
    unit_price FLOAT,
    product_cost FLOAT,
    product_rating FLOAT
) USING iceberg
PARTITIONED BY (product_id);



CREATE TEMPORARY VIEW products_t (
   product_id STRING,
    product_name STRING,
    product_category STRING,
    product_subcategory STRING,
    brand STRING,
    supplier STRING,
    unit_price FLOAT,
    product_cost FLOAT,
    product_rating FLOAT
) USING csv
OPTIONS(path '/opt/spark/data/e-commerce_archive/product_catalog.csv', header 'true');

select count(*) from products_t;
--1175

insert into lakehouse.ecomm.products
select * from products_t;

select count(*) from lakehouse.ecomm.products;
--1175