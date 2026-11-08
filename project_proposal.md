DS8003 - Management of Big Data and Big Data Tools  

Project Proposal 
Group 6: Spencer Huson, Hetal Makwana, Gagan Parhar, Ashish Michael 

A. Problem Definition  
E-commerce businesses often handle a diverse product catalog while serving clients across 
numerous regions and sales channels. Revenue alone may not accurately measure product 
performance in this context: while products with moderate sales may encourage customer 
loyalty or boost sales of other products, returns, cancelations, shipping expenses, discounts, 
and supplier costs can all lower the resulting profit on a product that appears successful.  
This project examines an e-commerce retailer's end-to-end sales data across 150,000+ 
transactions to identify which products should be expanded and promoted, and which should 
be scaled back or discontinued. Product profitability, consumer purchasing behavior, 
repeat-purchase trends, product connections, delivery performance, and the efficiency of 
marketing and discounting channels are all taken into account in this analysis. Focus is to be 
placed on low value products vs. those that contribute most to sustainable profit. 

B. Suggested solution   
We propose a big data analysis pipeline built on four tables of the dataset - customer, sales & 
customer analysis, orders, and products - to understand the business and propose suggested 
optimizations with a thorough analysis under five primary domains (producing our five core 
project insights): 

    ● Customers: Identify customers and segments that generate the most revenue, 
    segmented by demographics to understand who buys our products the most. Compare 
    marketing and sales channels by number of repeat customers/purchases. 
    
    ● Delivery: Compare and review orders that are completed, returned, and cancelled. 
    Correlate delivery days/delays vs. cancellations/return rates (e.g., arrived late, returned). 
    
    ● Products: Determine each product's profit accounting for returns, shipping, discounts, 
    and product cost. Identify items bought in combination (e.g., accessories with a device) 
    or products that result in recurring sales from those that are only purchased once. 
    
    ● Suppliers: Which suppliers' profitable products come from. Alternatives for a product 
    segment when a supplier is unable to deliver. Suppliers with more delays than others. 
    
    ● Marketing: Offering discounts to customers: growth in net profit, optimum level of 
    discounts to balance sales volumes vs. profits, marketing channels most successful. 
    
Together, these five areas will help explain why products perform the way they do and support 
decisions to expand, maintain, improve, reposition, or review product offerings. Each generates 
one of the five required data insights linked to our core problem definition. At least four tools 
from course lectures are expected to be used: 

    1. Store and partition the multi-table dataset using Hadoop HDFS and Apache Iceberg  
    2. Perform distributed data cleaning and missing-value handling using Apache Spark . 
    3. Execute profitability, discount, delivery, and customer queries using Spark SQL. 
    4. Model insights using Spark GraphFrames and Neo4j (Cypher). 
    
C. Dataset descriptions: 

E-Commerce Sales Analytics Dataset - 150K+ transactions from 2021 to 2025, providing a 
practical foundation for exploring the complete e-commerce business lifecycle. 
https://www.kaggle.com/datasets/datascikhan/e-commerce-sales-and-customer-analytics 
This dataset consists of 4 main tables: 

Customers, Sales & Customer Analytics, Orders, and Product Catalog. 

From these tables, we will combine attributes from all sources to get our final result set: 
    
    ● Customers (customer_id, customer_age, gender, customer_segment, customer_city, 
    customer_state, customer_country, region) 
    
    ● Sales & Customer Analytics (order_id, customer_id, order_date, order_status, 
    return_status, shipping_method, warehouse, delivery_days, estimated_delivery_days, 
    delivery_status, customer_rating, review_sentiment, customer_review, sales_channel, 
    marketing_channel) 
    
    ● Orders (order_id, product_id, quantity, unit_price, discount_percentage, 
    discount_amount, gross_sales, shipping_cost, net_sales) 
    
    ● Product Catalog (product_id, product_name, unit_price, product_cost, supplier, 
    product_category, product_subcategory, brand, product_rating) 
