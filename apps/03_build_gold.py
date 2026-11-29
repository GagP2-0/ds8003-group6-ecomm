# DS8003 V2
# Input tables: local.silver.customer, sales, orders, products.
# Output tables: local.gold.product_performance, customer_value, product_customer_segment, delivery_performance, supplier_stats, product_pairs, marketing_channel_performance

import os, csv, json, sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col,count, countDistinct, sum as spark_sum, min as spark_min, max as spark_max, avg, when, lit
dpath='/opt/spark/data/e-commerce_archive'

spark = (
    SparkSession.builder
    .appName("DS8003_Ecommerce_Build_Gold")
    .getOrCreate()
)

spark.sql('CREATE NAMESPACE IF NOT EXISTS local.gold')

# Safety: prevent accidental replacement of tables.
allow_gold_rebuild = '--overwrite' in sys.argv
silver_names= ['customer','sales','orders','products']
gold_names = ['product_performance', 'customer_value', 'product_customer_segment', 'delivery_performance', 'supplier_stats', 'product_pairs', 'marketing_channel_performance']
existing_gold = [name for name in gold_names if spark.catalog.tableExists(
    'local.gold.' + name)]
if existing_gold and not allow_gold_rebuild:
    raise RuntimeError('Gold tables already exist; will not overwrite: ' +', '.join(existing_gold) +'. Use --overwrite only when you intend to rebuild.')

customers = spark.table("local.silver.customer")
orders = spark.table("local.silver.sales")
items = spark.table("local.silver.orders").withColumnRenamed("product_cost", "extended_product_cost")
products = spark.table("local.silver.products")

#Create late flag based on complete status, delivery details exist, delivery days more than estimated delivery days
orders = orders.withColumn(
    "late_delivery_flag",
    F.when(
        (F.col("order_status") == "Completed")
        & F.col("delivery_days").isNotNull()
        & F.col("estimated_delivery_days").isNotNull(),
        F.col("delivery_days") > F.col("estimated_delivery_days")
    )
)


print("Silver Iceberg tables loaded:")

print("Customers:", customers.count())
print("Orders:", orders.count())
print("Order Items:", items.count())
print("Products:", products.count())


product_base = (items.join(products, on="product_id", how="left")
    .join(orders.select(
            "order_id",
            "customer_id",
            "order_status",
            "return_status",
            "late_delivery_flag",
            "repeat_customer_flag"
        ), on="order_id", how="left") )

gold_product_performance = (product_base
    .groupBy(
        "product_id",
        "product_name",
        "product_category",
        "product_subcategory",
        "brand",
        "supplier"
    )
    .agg( #calculate unique orders, customers, total quantity, sales, discounts, cost, profit, returns
        countDistinct("order_id").alias("order_count"),
        countDistinct("customer_id").alias("customer_count"),
        spark_sum("quantity").alias("units_sold"),
        spark_sum("gross_sales").alias("gross_sales"),
        spark_sum("discount_amount").alias("discount_amount"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("extended_product_cost").alias("extended_product_cost"),
        spark_sum("profit").alias("profit"),
        countDistinct(when(col("return_status") == "Returned", col("order_id"))).alias("returned_order_count"),
        countDistinct(when((col("order_status") == "Completed") & col("late_delivery_flag").isNotNull(), col("order_id"))).alias("eligible_delivery_order_count"),
        countDistinct(when(col("late_delivery_flag") == True, col("order_id"))).alias("late_delivery_count")
    )
)

print(f"gold_product_performance created. Row count: {gold_product_performance.count()}")

#add profit margin, return rate, late delivery rate, avg order value, avg discount percent using the aggregates created
gold_product_performance = (
    gold_product_performance.withColumn("profit_margin_pct", when(col("net_sales") != 0, col("profit") / col("net_sales") * 100))
    .withColumn("return_rate", when(col("order_count") != 0, col("returned_order_count") / col("order_count") * 100))
    .withColumn("late_delivery_rate", when(col("eligible_delivery_order_count") != 0, col("late_delivery_count")/ col("eligible_delivery_order_count")* 100))
    .withColumn("average_order_value", when(col("order_count") != 0, col("net_sales") / col("order_count")))
    .withColumn("sales_weighted_discount_pct", when(col("gross_sales") != 0, col("discount_amount") / col("gross_sales") * 100))
)

#count repeat customers per product
product_repeat_metrics = (
    product_base.groupBy("product_id").agg(countDistinct(when(col("repeat_customer_flag") == True, col("customer_id"))).alias("repeat_customer_count"))
)

gold_product_performance = (
    gold_product_performance
    .join(product_repeat_metrics, on="product_id", how="left")
    .withColumn("repeat_customer_rate",when(col("customer_count") != 0,col("repeat_customer_count") / col("customer_count") * 100))
)

gold_product_performance.printSchema()



gold_totals = gold_product_performance.agg(
    spark_sum("units_sold").alias("gold_units_sold"),
    spark_sum("gross_sales").alias("gold_gross_sales"),
    spark_sum("discount_amount").alias("gold_discount_amount"),
    spark_sum("net_sales").alias("gold_net_sales"),
    spark_sum("extended_product_cost").alias("gold_extended_product_cost"),
    spark_sum("profit").alias("gold_profit")
)

silver_item_totals = items.agg(
    spark_sum("quantity").alias("silver_units_sold"),
    spark_sum("gross_sales").alias("silver_gross_sales"),
    spark_sum("discount_amount").alias("silver_discount_amount"),
    spark_sum("net_sales").alias("silver_net_sales"),
    spark_sum("extended_product_cost").alias("silver_extended_product_cost"),
    spark_sum("profit").alias("silver_profit")
)

print("Gold Totals:")
gold_totals.show(truncate=False)

print("Silver Totals:")
silver_item_totals.show(truncate=False)


#save gold tables to iceberg
spark.sql('CREATE NAMESPACE IF NOT EXISTS local.gold')

#product performance
gold_product_performance.writeTo("local.gold.product_performance").using("iceberg").createOrReplace()



#customer value

customer_orders = (
    orders.groupBy("customer_id")
    .agg(
        countDistinct("order_id").alias("order_count"),
        spark_min("order_date").alias("first_order_date"),
        spark_max("order_date").alias("last_order_date"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("profit").alias("profit"))
    .withColumn("repeat_customer_flag", col("order_count") > 1)
    .withColumn("average_order_value",when(col("order_count") != 0,col("net_sales") / col("order_count")))
)

gold_customer_value = customer_orders.join(customers, on="customer_id", how="left")

gold_customer_value.writeTo("local.gold.customer_value").using("iceberg").createOrReplace()



#product + customer segment

product_customer_base = (
    items.join(
        orders.select(
            "order_id",
            "customer_id",
            "customer_segment",
            "repeat_customer_flag"
        ),on="order_id", how="left")
)

#per segment count customers, orders, sales, repeats, and profit
gold_product_customer_segment = (
    product_customer_base.groupBy("product_id","customer_segment")
    .agg(
        countDistinct("order_id").alias("order_count"),
        countDistinct("customer_id").alias("customer_count"),
        countDistinct(when(col("repeat_customer_flag") == True, col("customer_id"))).alias("repeat_customer_count"),
        spark_sum("quantity").alias("units_sold"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("profit").alias("profit")
    )
    .withColumn("repeat_customer_rate", when(col("customer_count") != 0,col("repeat_customer_count")/ col("customer_count") * 100))
    .withColumn("profit_margin_pct",when(col("net_sales") != 0,col("profit") / col("net_sales") * 100))
)

gold_product_customer_segment.writeTo("local.gold.product_customer_segment").using("iceberg").createOrReplace()

#delivery performance

# Distinct order-product combinations
order_product = items.select("order_id","product_id").distinct()

delivery_base = (
    order_product.join(
        orders.select(
            "order_id",
            "region",
            "warehouse",
            "shipping_method",
            "order_status",
            "return_status",
            "customer_rating",
            "late_delivery_flag"
        ),on="order_id", how="left")
)

gold_delivery_performance = (
    delivery_base.groupBy("product_id","region","warehouse","shipping_method")
    .agg(
        countDistinct("order_id").alias("order_count"),
        countDistinct(when((col("order_status") == "Completed") & col("late_delivery_flag").isNotNull(), col("order_id"))).alias("eligible_delivery_order_count"),
        countDistinct(when(col("late_delivery_flag") == True, col("order_id"))).alias("late_delivery_count"),
        countDistinct(when(col("return_status") == "Returned", col("order_id"))).alias("returned_order_count"),
        countDistinct(when(col("order_status") == "Cancelled", col("order_id"))).alias("cancelled_order_count"),
        avg("customer_rating").alias("avg_customer_rating")
    )
    .withColumn("late_delivery_rate", when(col("eligible_delivery_order_count") != 0, col("late_delivery_count")/ col("eligible_delivery_order_count") * 100))
    .withColumn("return_rate", when(col("order_count") != 0, col("returned_order_count") / col("order_count") * 100))
    .withColumn("cancellation_rate", when(col("order_count") != 0, col("cancelled_order_count") / col("order_count") * 100))
)

gold_delivery_performance.writeTo("local.gold.delivery_performance").using("iceberg").createOrReplace()


#supplier stats

supplier_base = (
    items
    .join(products.select("product_id","supplier","product_category","product_subcategory"), on="product_id", how="left")
    .join(orders.select("order_id","customer_id","return_status","late_delivery_flag","order_status"), on="order_id", how="left")
)

gold_supplier_stats = (
    supplier_base
    .groupBy("supplier","product_id","product_category","product_subcategory")
    .agg(
        countDistinct("order_id").alias("order_count"),
        countDistinct("customer_id").alias("customer_count"),
        spark_sum("net_sales").alias("supplier_sales"),
        spark_sum("profit").alias("supplier_profit"),
        countDistinct(when(col("return_status") == "Returned", col("order_id"))).alias("returned_order_count"),
        countDistinct(when((col("order_status") == "Completed") & col("late_delivery_flag").isNotNull(), col("order_id"))).alias("eligible_delivery_order_count"),
        countDistinct(when(col("late_delivery_flag") == True, col("order_id"))).alias("late_delivery_count")
    )
    .withColumn("return_rate", when(col("order_count") != 0, col("returned_order_count") / col("order_count") * 100))
    .withColumn("late_delivery_rate", when(col("eligible_delivery_order_count") != 0, col("late_delivery_count") / col("eligible_delivery_order_count") * 100))
    .withColumn("supplier_alternative_count", lit(None).cast("int")) #TBD, placeholder
)

supplier_totals = gold_supplier_stats.agg(
        spark_sum("supplier_sales").alias("all_supplier_sales"),
        spark_sum("supplier_profit").alias("all_supplier_profit")
    ).collect()[0]


total_supplier_sales = supplier_totals["all_supplier_sales"]
total_supplier_profit = supplier_totals["all_supplier_profit"]

gold_supplier_stats=(
    gold_supplier_stats.withColumn("supplier_sales_share_pct", when(lit(total_supplier_sales) != 0, col("supplier_sales") / lit(total_supplier_sales) * 100))
    .withColumn("supplier_profit_share_pct", when(lit(total_supplier_profit) != 0, col("supplier_profit") / lit(total_supplier_profit) * 100))
    )

gold_supplier_stats.writeTo("local.gold.supplier_stats").using("iceberg").createOrReplace()

print("gold_supplier_stats written")

#product pairs

#unique items per basket
basket = items.select("order_id","product_id").distinct()

#minimum 2 items to include in analysis
eligible_basket_orders = basket.groupBy("order_id").agg(countDistinct("product_id").alias("distinct_products")).filter(col("distinct_products") >= 2)

eligible_basket_order_count = eligible_basket_orders.count()

order_pairs = (
    basket.alias("a")
    .join(basket.alias("b"), (col("a.order_id") == col("b.order_id")) & (col("a.product_id") < col("b.product_id")), how="inner")
    .select(col("a.order_id").alias("order_id"), col("a.product_id").alias("product_a"), col("b.product_id").alias("product_b"))
)

pair_order_counts = order_pairs.groupBy("product_a","product_b").agg(countDistinct("order_id").alias("co_purchase_count"))

product_order_counts = basket.groupBy("product_id").agg(countDistinct("order_id").alias("product_order_count"))

pair_order_counts = (
    pair_order_counts
    .join(product_order_counts.withColumnRenamed("product_id", "product_a").withColumnRenamed("product_order_count","product_a_order_count"),on="product_a", how="left")
    .join(product_order_counts.withColumnRenamed("product_id", "product_b").withColumnRenamed("product_order_count","product_b_order_count"),on="product_b", how="left")
)

customer_product = (
    orders.select("order_id","customer_id")
    .join(basket,on="order_id",how="inner")
    .select("customer_id","product_id")
    .distinct()
)

customer_pairs = (
    customer_product.alias("a")
    .join(customer_product.alias("b"),(col("a.customer_id") == col("b.customer_id")) & (col("a.product_id") < col("b.product_id")), how="inner")
    .groupBy(col("a.product_id").alias("product_a"), col("b.product_id").alias("product_b"))
    .agg(countDistinct(col("a.customer_id")).alias("shared_customer_count"))
)

gold_product_pairs = (
    pair_order_counts
    .join(customer_pairs,on=["product_a", "product_b"],how="left")
    .withColumn("co_purchase_support", when(lit(eligible_basket_order_count) != 0, col("co_purchase_count") / lit(eligible_basket_order_count) * 100))
    .withColumn("confidence_a_to_b", when(col("product_a_order_count") != 0, col("co_purchase_count") / col("product_a_order_count") * 100))
    .withColumn("confidence_b_to_a", when(col("product_b_order_count") != 0, col("co_purchase_count") / col("product_b_order_count") * 100))
)

gold_product_pairs.writeTo("local.gold.product_pairs").using("iceberg").createOrReplace()

print("gold_product_pairs written")

#marketing channel

marketing_base = items.join(orders.select("order_id","customer_id","marketing_channel", "sales_channel","repeat_customer_flag"), on="order_id", how="left")

gold_marketing_channel_performance = (
    marketing_base.groupBy("product_id", "marketing_channel", "sales_channel")
    .agg(countDistinct("order_id").alias("channel_order_count"),
        countDistinct("customer_id").alias("channel_customer_count"),
        countDistinct(when(col("repeat_customer_flag") == True, col("customer_id"))).alias("channel_repeat_customer_count"),
        spark_sum("gross_sales").alias("gross_sales"),
        spark_sum("discount_amount").alias("discount_amount"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("profit").alias("profit")
    )
    .withColumn("channel_repeat_customer_rate", when(col("channel_customer_count") != 0,col("channel_repeat_customer_count") / col("channel_customer_count") * 100))
    .withColumn("profit_margin_pct", when(col("net_sales") != 0, col("profit") / col("net_sales") * 100))
    .withColumn("sales_weighted_discount_pct", when(col("gross_sales") != 0, col("discount_amount") / col("gross_sales") * 100))
)

gold_marketing_channel_performance.writeTo("local.gold.marketing_channel_performance").using("iceberg").createOrReplace()

print("gold_marketing_channel_performance written")

# Validation
gold_counts = [
    ("product_performance", spark.table("local.gold.product_performance").count()    ),
    ("customer_value",spark.table("local.gold.customer_value").count()),
    ("product_customer_segment",spark.table("local.gold.product_customer_segment").count()),
    ("delivery_performance",spark.table("local.gold.delivery_performance").count()),
    ("supplier_stats",spark.table("local.gold.supplier_stats").count()),
    ("product_pairs",spark.table("local.gold.product_pairs").count()),
    ("marketing_channel_performance",spark.table("local.gold.marketing_channel_performance").count())
]

for table_name, row_count in gold_counts:
    print(f"{table_name}: {row_count}")

#checks

# Customer value should equal active customers
active_customers = orders.select("customer_id").distinct().count()

gold_customer_count = spark.table("local.gold.customer_value").count()

print(f"Customer value rows vs active customers: {gold_customer_count}, {active_customers}")


# Supplier financial totals should match items totals
supplier_check = spark.table("local.gold.supplier_stats").agg(spark_sum("supplier_sales").alias("supplier_sales"), spark_sum("supplier_profit").alias("supplier_profit")).collect()[0]

item_check = items.agg(spark_sum("net_sales").alias("item_sales"),spark_sum("profit").alias("item_profit")).collect()[0]

print(f"Supplier sales vs item sales: {supplier_check['supplier_sales']}, {item_check['item_sales']}")

print(f"Supplier profit vs item profit: {supplier_check['supplier_profit']}, {item_check['item_profit']}")


# Marketing financial totals should match items table.
marketing_check = spark.table("local.gold.marketing_channel_performance").agg(spark_sum("net_sales").alias("marketing_sales"), spark_sum("profit").alias("marketing_profit")).collect()[0]

print(f"Marketing sales vs Silver item sales: {marketing_check['marketing_sales']}, {item_check['item_sales']}")

print(f"Marketing profit vs Silver item profit: {marketing_check['marketing_profit']}, {item_check['item_profit']}")


# Product x customer segment financials should match
segment_check = spark.table("local.gold.product_customer_segment").agg(spark_sum("net_sales").alias("segment_sales"), spark_sum("profit").alias("segment_profit")).collect()[0]


print(f"Segment sales vs Silver item sales: {segment_check['segment_sales']}, {item_check['item_sales']}")

print(f"Segment profit vs Silver item profit: {segment_check['segment_profit']}, {item_check['item_profit']}")


# Known delivery results
late_count = orders.filter(col("late_delivery_flag") == True).count()

print(f"Global late completed orders: {late_count}")


# quantity mismatches
quantity_mismatch_count = orders.filter(col("quantity_mismatch_flag") == True).count()

print(f"Quantity mismatch orders: {quantity_mismatch_count}")




# Verification summary
expected_counts = {
    "product_performance": 1175,
    "customer_value": 24911,
    "product_customer_segment": 4700,
    "delivery_performance": 238294,
    "supplier_stats": 1175,
    "product_pairs": 369814,
    "marketing_channel_performance": 45151,
}

actual_counts = {}
comparison = []
for name, expected in expected_counts.items():
    actual = spark.table("local.gold." + name).count()
    actual_counts[name] = actual
    state = "MATCH" if expected == actual else "INVESTIGATE"
    comparison.append((name, expected, actual, state))
    print(f"[ALIGNMENT] {name}: V1={expected:,}; V2={actual:,}; {state}")

# Verify the aggregation between versions
item_totals = items.agg(spark_sum("net_sales").alias("sales"), spark_sum("profit").alias("profit")).first()
financial_checks = {}
segments=[
    ("product_performance", "net_sales", "profit"),
    ("product_customer_segment", "net_sales", "profit"),
    ("supplier_stats", "supplier_sales", "supplier_profit"),
    ("marketing_channel_performance", "net_sales", "profit"),
]
for name, sales_col, profit_col in segments:
    row = spark.table("local.gold." + name).agg(spark_sum(sales_col).alias("sales"), spark_sum(profit_col).alias("profit")).first()
    financial_checks[name] = {
        "sales_sum": row["sales"], "profit_sum": row["profit"],
        "sales_diff_from_items": row["sales"] - item_totals["sales"],
        "profit_diff_from_items": row["profit"] - item_totals["profit"],
    }
    print(f"{name}: " + str(financial_checks[name]))

with open (dpath+"/gold_alignment_counts.csv", "w", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["gold_table", "v1_reference_rows", "v2_aligned_rows", "status"])
    writer.writerows(comparison)
    f.close()


if any(status != "MATCH" for _, _, _, status in comparison):
    print("Warning: Some gold row counts differ from the V1 reference. See gold_alignment_counts.csv.")
else:
    print("Success: All gold table row counts match V1 reference.")

spark.stop()
